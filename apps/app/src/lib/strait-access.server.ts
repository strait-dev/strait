/**
 * What the Strait API needs from sign-in: who belongs to each organization,
 * and which sessions ended.
 *
 * The dashboard's database is the source of truth. Strait keeps a copy of
 * membership, so every change here is sent on.
 *
 * The calls about one organization go out one after the other, over every
 * process of the dashboard, and the member list is read when the turn comes.
 * So the last call always carries what the database says. Each call says when
 * the database was read, so that Strait can refuse one that arrives late. A
 * call that fails is followed by new ones until the copy matches again.
 */
import type { Pool, PoolClient } from "pg";
import {
  NewerMembersError,
  removeMember,
  revokeSessionIds,
  syncMembers,
} from "@/lib/instance-api.server";
import { captureException } from "@/lib/sentry";

const OWNER_ROLE = "owner";
/** From the most rights to the least. */
const ORGANIZATION_ROLES = [OWNER_ROLE, "admin", "member"];
/** How long a call waits for the turn of its organization in another process. */
const TURN_TIMEOUT = "15s";
/**
 * The waits before each new try. The first is longer than the timeout of a
 * call, so that a try never overtakes the call it repairs.
 */
const REPAIR_DELAYS_MS = [
  10_000,
  30_000,
  2 * 60_000,
  10 * 60_000,
  30 * 60_000,
  2 * 60 * 60_000,
];

/** How often a refused call is made again with a new read, in one turn. */
const MAX_READS = 3;

type Member = { userId: string; role: string };

/** The last call of each organization in this process, which the next awaits. */
const lastCalls = new Map<string, Promise<unknown>>();

const withLock = async <T>(
  pool: Pool,
  organizationId: string,
  work: (client: PoolClient) => Promise<T>
): Promise<T> => {
  const client = await pool.connect();
  let broken: Error | undefined;
  // Without a listener, a connection lost during `work` would end the process.
  const onError = (error: Error) => {
    broken = error;
  };
  client.on("error", onError);
  try {
    await client.query("BEGIN");
    await client.query(`SET LOCAL lock_timeout = '${TURN_TIMEOUT}'`);
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
      [`strait-members:${organizationId}`]
    );
    const result = await work(client);
    // This fails when the connection, and with it the lock, was lost.
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK").catch((rollbackError: Error) => {
      broken = rollbackError;
    });
    throw error;
  } finally {
    client.removeListener("error", onError);
    client.release(broken);
  }
};

/**
 * Runs `work` when every earlier call about the organization has ended, here
 * and in the other processes. Calls of this process wait for each other first,
 * so that they hold one connection of the pool and not one each.
 */
const inTurn = <T>(
  pool: Pool,
  organizationId: string,
  work: (client: PoolClient) => Promise<T>
): Promise<T> => {
  const previous = lastCalls.get(organizationId) ?? Promise.resolve();
  const call = previous.then(() => withLock(pool, organizationId, work));
  const settled = call.then(
    () => undefined,
    () => undefined
  );
  lastCalls.set(organizationId, settled);
  settled.then(() => {
    if (lastCalls.get(organizationId) === settled) {
      lastCalls.delete(organizationId);
    }
  });
  return call;
};

/**
 * The time of the database, which every process shares. Read it before the
 * list, so that a list is never older than its time says.
 */
const readTime = async (client: PoolClient): Promise<string> => {
  const result = await client.query<{ read_at: string }>(
    `SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS read_at`
  );
  return result.rows[0].read_at;
};

/**
 * Reads the database and sends what it says. When Strait has a newer read, the
 * database is read again: the refused call itself is never sent twice.
 */
const readAndSend = async (
  client: PoolClient,
  readThenSend: (readAt: string) => Promise<void>
): Promise<void> => {
  for (let reads = 1; ; reads += 1) {
    try {
      return await readThenSend(await readTime(client));
    } catch (error) {
      if (!(error instanceof NewerMembersError) || reads === MAX_READS) {
        throw error;
      }
    }
  }
};

/** Ends a person's access in Strait. Call it with the turn of the organization. */
const sendRemoval = (
  client: PoolClient,
  organizationId: string,
  userId: string
): Promise<void> =>
  readAndSend(client, (readAt) => removeMember(organizationId, userId, readAt));

const listMembers = async (
  client: PoolClient,
  organizationId: string
): Promise<Member[]> => {
  const result = await client.query<Member>(
    'SELECT "userId", role FROM member WHERE "organizationId" = $1',
    [organizationId]
  );
  return result.rows;
};

const rolesOf = (member: Member): string[] =>
  member.role.split(",").map((role) => role.trim());

/** Strait takes one role for each member, and refuses a list with another. */
const roleOf = (member: Member): string => {
  const roles = rolesOf(member);
  return ORGANIZATION_ROLES.find((role) => roles.includes(role)) ?? "member";
};

/**
 * Makes Strait's members match the list that the database has now. An
 * organization without members is gone, so `former` members are removed.
 */
const sendMembers = (
  client: PoolClient,
  organizationId: string,
  former: string[]
): Promise<void> =>
  readAndSend(client, async (readAt) => {
    const members = await listMembers(client, organizationId);
    if (members.length === 0) {
      for (const userId of former) {
        await sendRemoval(client, organizationId, userId);
      }
      return;
    }
    await syncMembers(
      organizationId,
      members.map((member) => ({
        user_id: member.userId,
        role: roleOf(member),
      })),
      readAt
    );
  });

type Repair = {
  former: Set<string>;
  tries: number;
  timer: ReturnType<typeof setTimeout>;
};

/** The organizations whose copy in Strait may not match, with the next try. */
const repairs = new Map<string, Repair>();

const endRepair = (organizationId: string): void => {
  clearTimeout(repairs.get(organizationId)?.timer);
  repairs.delete(organizationId);
};

const scheduleRepair = (
  pool: Pool,
  organizationId: string,
  former: string[] = [],
  tries = 0
): void => {
  const current = repairs.get(organizationId);
  clearTimeout(current?.timer);
  const everyFormer = new Set([...(current?.former ?? []), ...former]);
  const delay = REPAIR_DELAYS_MS[tries];
  if (delay === undefined) {
    repairs.delete(organizationId);
    captureException(new Error("Gave up the sync of organization members"), {
      tags: { feature: "access", action: "sync_members" },
      extra: { organizationId },
    });
    return;
  }
  const timer = setTimeout(async () => {
    try {
      await inTurn(pool, organizationId, (client) =>
        sendMembers(client, organizationId, [...everyFormer])
      );
      // A call that failed during this try has set its own next try.
      if (repairs.get(organizationId) === repair) {
        endRepair(organizationId);
      }
    } catch (error) {
      console.error(
        "Failed to repair organization members",
        organizationId,
        error
      );
      scheduleRepair(pool, organizationId, [], tries + 1);
    }
  }, delay);
  timer.unref?.();
  const repair: Repair = { former: everyFormer, tries, timer };
  repairs.set(organizationId, repair);
};

/** `inTurn`, and new tries later when the call failed or its answer was lost. */
const inTurnOrRepair = async <T>(
  pool: Pool,
  organizationId: string,
  work: (client: PoolClient) => Promise<T>,
  former: string[] = []
): Promise<T> => {
  try {
    return await inTurn(pool, organizationId, work);
  } catch (error) {
    scheduleRepair(pool, organizationId, former);
    throw error;
  }
};

/**
 * Makes Strait's members of an organization match the dashboard's. Sending it
 * again changes nothing, so it also backfills and repairs.
 *
 * `former` are the members of an organization that was deleted.
 */
export const syncOrganizationMembers = (
  pool: Pool,
  organizationId: string,
  former: string[] = []
): Promise<void> =>
  inTurnOrRepair(
    pool,
    organizationId,
    (client) => sendMembers(client, organizationId, former),
    former
  );

/** Ends a member's access in Strait, with every project role they hold. */
export const removeOrganizationMember = (
  pool: Pool,
  organizationId: string,
  userId: string
): Promise<void> =>
  inTurnOrRepair(pool, organizationId, (client) =>
    sendRemoval(client, organizationId, userId)
  );

/**
 * Removes everyone from Strait before the organization itself is deleted, and
 * returns who that was.
 */
export const removeAllOrganizationMembers = (
  pool: Pool,
  organizationId: string
): Promise<string[]> =>
  inTurnOrRepair(pool, organizationId, async (client) => {
    const members = await listMembers(client, organizationId);
    for (const member of members) {
      await sendRemoval(client, organizationId, member.userId);
    }
    return members.map((member) => member.userId);
  });

/**
 * Removes a member who is about to leave, so that a failure stops them leaving
 * with their access intact. The only owner cannot leave, so nothing is sent for
 * them.
 */
export const removeLeavingMember = (
  pool: Pool,
  organizationId: string,
  userId: string
): Promise<void> =>
  inTurnOrRepair(pool, organizationId, async (client) => {
    const members = await listMembers(client, organizationId);
    const isOwner = (member: Member) => rolesOf(member).includes(OWNER_ROLE);
    const leaving = members.find((member) => member.userId === userId);
    if (!leaving) {
      return;
    }
    if (isOwner(leaving) && members.filter(isOwner).length <= 1) {
      return;
    }
    await sendRemoval(client, organizationId, userId);
  });

/**
 * Tells Strait that sessions ended, so their tokens stop at once. Nothing is
 * sent when session tokens are not configured, because none were issued.
 */
export const revokeSessions = async (sessionIds: string[]): Promise<void> => {
  if (!process.env.SESSION_AUDIENCE) {
    return;
  }
  await revokeSessionIds(sessionIds);
};
