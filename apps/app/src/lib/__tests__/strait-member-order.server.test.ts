// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const strait = vi.hoisted(() => ({
  /** The members that Strait has. */
  members: new Map<string, string>(),
  Newer: class extends Error {},
  calls: [] as string[],
  /** The time that each call said the database was read at. */
  times: [] as string[],
  /** Awaited by each call before it is applied. */
  gate: undefined as undefined | ((call: string) => Promise<void> | undefined),
}));

const take = async (call: string, readAt: string, apply: () => void) => {
  strait.calls.push(call);
  strait.times.push(readAt);
  await strait.gate?.(call);
  apply();
};

vi.mock("@/lib/instance-api.server", () => ({
  NewerMembersError: strait.Newer,
  syncMembers: (_organizationId: string, members: Sent[], readAt: string) =>
    take("sync", readAt, () => {
      strait.members = new Map(
        members.map(({ user_id, role }) => [user_id, role])
      );
    }),
  removeMember: (_organizationId: string, userId: string, readAt: string) =>
    take(`remove ${userId}`, readAt, () => {
      strait.members.delete(userId);
    }),
  revokeSessionIds: vi.fn(),
}));
vi.mock("@/lib/sentry", () => ({ captureException: vi.fn() }));

type Sent = { user_id: string; role: string };
type Access = typeof import("@/lib/strait-access.server");

let rows: { userId: string; role: string }[];
/** The advisory lock of PostgreSQL, which every process shares. */
let lock: { held: boolean; waiting: (() => void)[] };
/** The clock of PostgreSQL, which every process shares. */
let clock: number;
let statements: string[];
let connections: { open: number; most: number };

const acquire = () =>
  new Promise<void>((resolve) => {
    if (lock.held) {
      lock.waiting.push(resolve);
      return;
    }
    lock.held = true;
    resolve();
  });
const unlock = () => {
  const next = lock.waiting.shift();
  if (next) {
    next();
    return;
  }
  lock.held = false;
};

const pool = {
  connect: () => {
    let holds = false;
    connections.open += 1;
    connections.most = Math.max(connections.most, connections.open);
    return Promise.resolve({
      query: async (text: string) => {
        if (text.includes("pg_advisory_xact_lock")) {
          await acquire();
          holds = true;
        }
        if ((text === "COMMIT" || text === "ROLLBACK") && holds) {
          holds = false;
          unlock();
        }
        statements.push(text);
        if (text.includes("clock_timestamp()")) {
          clock += 1;
          return { rows: [{ read_at: `time-${clock}` }] };
        }
        return { rows: text.includes("FROM member") ? [...rows] : [] };
      },
      on: () => undefined,
      removeListener: () => undefined,
      release: () => {
        connections.open -= 1;
      },
    });
  },
} as never;

/** The module as another process of the dashboard has it. */
const startProcess = async (): Promise<Access> => {
  vi.resetModules();
  return await import("@/lib/strait-access.server");
};

const holdNext = (name: string) => {
  let release: (() => void) | undefined;
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  let reached: (() => void) | undefined;
  const started = new Promise<void>((resolve) => {
    reached = resolve;
  });
  strait.gate = (call) => {
    if (call !== name) {
      return;
    }
    strait.gate = undefined;
    reached?.();
    return held;
  };
  return { release: () => release?.(), started };
};

const settle = () => new Promise((resolve) => setTimeout(resolve, 5));

beforeEach(() => {
  rows = [
    { userId: "owner", role: "owner" },
    { userId: "person", role: "admin" },
  ];
  strait.members = new Map(rows.map(({ userId, role }) => [userId, role]));
  strait.calls = [];
  strait.times = [];
  clock = 0;
  statements = [];
  strait.gate = undefined;
  lock = { held: false, waiting: [] };
  connections = { open: 0, most: 0 };
});

afterEach(() => {
  vi.useRealTimers();
  expect(connections.open, "every connection goes back").toBe(0);
});

describe("calls about the members of one organization", () => {
  it.each([
    ["the same process", false],
    ["another process", true],
  ])("a removal waits for a sync that runs in %s", async (_name, other) => {
    const first = await startProcess();
    const second = other ? await startProcess() : first;
    const sync = holdNext("sync");
    const syncing = first.syncOrganizationMembers(pool, "org-1");
    await sync.started;

    const removing = second.removeOrganizationMember(pool, "org-1", "person");
    await settle();
    expect(strait.calls).toEqual(["sync"]);
    sync.release();
    await Promise.all([syncing, removing]);

    expect(strait.calls).toEqual(["sync", "remove person"]);
    expect([...strait.members.keys()]).toEqual(["owner"]);
  });

  it("each say when the database was read, in the order of their turns", async () => {
    const first = await startProcess();
    const second = await startProcess();
    const sync = holdNext("sync");
    const syncing = first.syncOrganizationMembers(pool, "org-1");
    await sync.started;
    const removing = second.removeOrganizationMember(pool, "org-1", "person");
    await settle();
    expect(clock, "a call that waits has not read the time").toBe(1);
    sync.release();
    await Promise.all([syncing, removing]);

    expect(strait.calls).toEqual(["sync", "remove person"]);
    expect(strait.times).toEqual(["time-1", "time-2"]);
  });

  it.each([
    "sync",
    "remove person",
  ])("read the database again when Strait has a newer list: %s", async (name) => {
    const access = await startProcess();
    strait.gate = () => {
      strait.gate = undefined;
      // Another change is stored while the refused call is on its way.
      rows = [{ userId: "owner", role: "owner" }];
      return Promise.reject(new strait.Newer());
    };
    await (name === "sync"
      ? access.syncOrganizationMembers(pool, "org-1")
      : access.removeOrganizationMember(pool, "org-1", "person"));

    expect(strait.calls).toEqual([name, name]);
    expect(strait.times).toEqual(["time-1", "time-2"]);
    expect([...strait.members.keys()]).toEqual(["owner"]);
  });

  it("fail when Strait refuses every read", async () => {
    vi.useFakeTimers();
    const access = await startProcess();
    strait.gate = () => Promise.reject(new strait.Newer());

    await expect(
      access.removeOrganizationMember(pool, "org-1", "person")
    ).rejects.toBeInstanceOf(strait.Newer);
    expect(strait.times).toEqual(["time-1", "time-2", "time-3"]);
  });

  it("a sync reads the time with its turn and before the list", async () => {
    const access = await startProcess();
    await access.syncOrganizationMembers(pool, "org-1");

    const place = (part: string) =>
      statements.findIndex((text) => text.includes(part));
    expect(place("pg_advisory_xact_lock")).toBeLessThan(
      place("clock_timestamp()")
    );
    expect(place("clock_timestamp()")).toBeLessThan(place("FROM member"));
  });

  it("a sync reads the list when its turn comes", async () => {
    const first = await startProcess();
    const second = await startProcess();
    const held = holdNext("remove person");
    const removing = first.removeOrganizationMember(pool, "org-1", "person");
    await held.started;
    const syncing = second.syncOrganizationMembers(pool, "org-1");
    await settle();

    rows = [{ userId: "owner", role: "owner" }];
    held.release();
    await Promise.all([removing, syncing]);

    expect([...strait.members.keys()]).toEqual(["owner"]);
  });

  it("hold one connection however many wait", async () => {
    const access = await startProcess();
    await Promise.all(
      Array.from({ length: 20 }, () =>
        access.syncOrganizationMembers(pool, "org-1")
      )
    );

    expect(connections.most).toBe(1);
  });

  it("go on after one that failed", async () => {
    const access = await startProcess();
    strait.gate = () => {
      strait.gate = undefined;
      return Promise.reject(new Error("down"));
    };

    await expect(access.syncOrganizationMembers(pool, "org-1")).rejects.toThrow(
      "down"
    );
    await access.removeOrganizationMember(pool, "org-1", "person");

    expect(strait.members.has("person")).toBe(false);
  });

  it("send one role for a member who has two", async () => {
    const access = await startProcess();
    rows = [
      { userId: "owner", role: "member, owner" },
      { userId: "person", role: "unknown" },
    ];

    await access.syncOrganizationMembers(pool, "org-1");

    expect(Object.fromEntries(strait.members)).toEqual({
      owner: "owner",
      person: "member",
    });
  });
});

describe("a sync that failed", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.spyOn(console, "error").mockImplementation(() => undefined);
  });

  it("is tried again until the members match", async () => {
    const access = await startProcess();
    rows = [{ userId: "owner", role: "owner" }];
    strait.gate = () => Promise.reject(new Error("down"));
    await expect(access.syncOrganizationMembers(pool, "org-1")).rejects.toThrow(
      "down"
    );
    await vi.advanceTimersByTimeAsync(60_000);
    expect(strait.calls.length).toBeGreaterThan(2);
    expect(strait.members.has("person")).toBe(true);

    strait.gate = undefined;
    await vi.advanceTimersByTimeAsync(10 * 60_000);

    expect([...strait.members.keys()]).toEqual(["owner"]);
    const { length } = strait.calls;
    await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);
    expect(strait.calls).toHaveLength(length);
  });

  it("is not tried for ever, and says so", async () => {
    const access = await startProcess();
    const { captureException } = await import("@/lib/sentry");
    strait.gate = () => Promise.reject(new Error("down"));
    await access.syncOrganizationMembers(pool, "org-1").catch(() => undefined);

    await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);

    expect(strait.calls).toHaveLength(7);
    expect(captureException).toHaveBeenCalledTimes(1);
  });

  it("of a deleted organization still removes who was in it", async () => {
    const access = await startProcess();
    rows = [];
    strait.gate = () => Promise.reject(new Error("down"));
    await expect(
      access.syncOrganizationMembers(pool, "org-1", ["owner", "person"])
    ).rejects.toThrow("down");

    strait.gate = undefined;
    await vi.advanceTimersByTimeAsync(60_000);

    expect(strait.members.size).toBe(0);
  });
});
