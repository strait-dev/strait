/**
 * The only module that holds the internal secret, for the calls that no
 * signed-in person can make: the first project of a new account, the members of
 * an organization, and the end of sessions.
 *
 * The secret passes every permission check of the Strait API. A call that a
 * person makes goes through `api-client.server.ts` with the token of that
 * person, and is never added here. `__tests__/internal-secret-policy.test.ts`
 * fails when another file names the secret, and when this list or the files
 * that import this module change.
 */

const DEFAULT_API_BASE_URL = "http://localhost:8080";
const REQUEST_TIMEOUT_MS = 5000;

/**
 * Every call that uses the internal secret, and why the token of a person
 * cannot make it.
 */
export const INSTANCE_CALLS = {
  createFirstProject: {
    method: "POST",
    path: "/v2/projects",
    reason:
      "It runs while the account is created. No session exists yet, so there is no person to sign a token for.",
  },
  syncMembers: {
    method: "PUT",
    path: "/v2/instance/organizations/{organization_id}/members",
    reason:
      "It tells the API who is in an organization, which is where the rights of every person come from. A person must not be able to write it.",
  },
  removeMember: {
    method: "DELETE",
    path: "/v2/instance/organizations/{organization_id}/members/{user_id}",
    reason:
      "It ends the access of a person who left or was removed. The API takes the member list only from the dashboard server.",
  },
  revokeSessions: {
    method: "POST",
    path: "/v2/instance/sessions/revoke",
    reason:
      "It refuses the tokens of sessions that ended, so no valid token is left to make the call with.",
  },
} as const;

type InstanceCall = keyof typeof INSTANCE_CALLS;

type CallOptions = {
  /** Values for the `{name}` segments of the path. */
  segments?: Record<string, string>;
  /** The person the call is for. The API trusts it. */
  actorId?: string;
  body?: unknown;
};

const PATH_PARAMETER = /\{(\w+)\}/g;

/** Whether this deployment has the internal secret. */
export const hasInstanceAccess = (): boolean => !!process.env.INTERNAL_SECRET;

const pathOf = (call: InstanceCall, options: CallOptions): string =>
  INSTANCE_CALLS[call].path.replace(PATH_PARAMETER, (_match, name: string) => {
    const value = options.segments?.[name];
    if (!value || value === "." || value === "..") {
      throw new Error(`Strait call ${call} needs a valid ${name}`);
    }
    return encodeURIComponent(value);
  });

const MEMBER_CALLS = new Set<InstanceCall>(["syncMembers", "removeMember"]);

/** Strait has applied a newer read of the members than the one that was sent. */
export class NewerMembersError extends Error {}

const send = async (
  call: InstanceCall,
  options: CallOptions
): Promise<Response> => {
  // Throwing matters: a removal or a sign-out that was silently not sent would
  // leave the person with their access.
  const secret = process.env.INTERNAL_SECRET;
  if (!secret) {
    throw new Error("INTERNAL_SECRET is not configured");
  }
  const { method } = INSTANCE_CALLS[call];
  const path = pathOf(call, options);
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "X-Internal-Secret": secret,
  };
  if (options.actorId) {
    headers["X-Actor-Id"] = options.actorId;
  }
  const baseUrl = process.env.STRAIT_API_URL || DEFAULT_API_BASE_URL;
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    // A redirect to another host would carry the secret there.
    redirect: "error",
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (response.status === 409 && MEMBER_CALLS.has(call)) {
    throw new NewerMembersError(`Strait ${method} ${path} has a newer list`);
  }
  if (!response.ok) {
    throw new Error(
      `Strait ${method} ${path} failed with status ${response.status}`
    );
  }
  return response;
};

/**
 * Creates the project a new account starts with. Nobody is signed in yet, so
 * the secret says who makes it, and the API makes that person its admin.
 */
export const createFirstProject = async (
  organizationId: string,
  name: string,
  creatorId: string
): Promise<{ id: string; slug: string }> => {
  const response = await send("createFirstProject", {
    actorId: creatorId,
    body: { organization_id: organizationId, name },
  });
  return (await response.json()) as { id: string; slug: string };
};

/**
 * `readAt` is when the dashboard's database was read. The API keeps the newest
 * one and refuses an older one with a {@link NewerMembersError}.
 */
export const syncMembers = async (
  organizationId: string,
  members: { user_id: string; role: string }[],
  readAt: string
): Promise<void> => {
  await send("syncMembers", {
    segments: { organization_id: organizationId },
    body: { members, read_at: readAt },
  });
};

export const removeMember = async (
  organizationId: string,
  userId: string,
  readAt: string
): Promise<void> => {
  await send("removeMember", {
    segments: { organization_id: organizationId, user_id: userId },
    body: { read_at: readAt },
  });
};

export const revokeSessionIds = async (sessionIds: string[]): Promise<void> => {
  await send("revokeSessions", { body: { session_ids: sessionIds } });
};
