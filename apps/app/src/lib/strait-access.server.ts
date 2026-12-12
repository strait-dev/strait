/**
 * What the Strait API needs from sign-in: who belongs to each organization,
 * which sessions ended, and the short-lived tokens that stand for a session.
 *
 * The dashboard's database is the source of truth. Strait keeps a copy of
 * membership, so every change here is sent on.
 */
import { SignJWT } from "jose";
import type { Pool } from "pg";
import { OIDC_ALGORITHM, OIDC_KEY_ID } from "@/lib/oauth-scopes";
import { getOIDCPrivateKey } from "@/lib/oidc-key.server";

/** The longest the Strait API accepts a session token for. */
export const SESSION_TOKEN_TTL_SECONDS = 300;

const REQUEST_TIMEOUT_MS = 5000;
const OWNER_ROLE = "owner";

type Member = { userId: string; role: string };

const sendToStrait = async (
  method: "POST" | "PUT" | "DELETE",
  path: string,
  body?: unknown
): Promise<void> => {
  const secret = process.env.INTERNAL_SECRET;
  if (!secret) {
    return;
  }
  const baseUrl = process.env.STRAIT_API_URL || "http://localhost:8080";
  const response = await fetch(`${baseUrl}${path}`, {
    method,
    headers: {
      "Content-Type": "application/json",
      "X-Internal-Secret": secret,
    },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (!response.ok) {
    throw new Error(
      `Strait ${method} ${path} failed with status ${response.status}`
    );
  }
};

const membersPath = (organizationId: string): string =>
  `/v1/organizations/${encodeURIComponent(organizationId)}/members`;

const listMembers = async (
  pool: Pool,
  organizationId: string
): Promise<Member[]> => {
  const result = await pool.query<Member>(
    'SELECT "userId", role FROM member WHERE "organizationId" = $1',
    [organizationId]
  );
  return result.rows;
};

/**
 * Makes Strait's members of an organization match the dashboard's. Sending it
 * again changes nothing, so it also backfills and repairs.
 */
export const syncOrganizationMembers = async (
  pool: Pool,
  organizationId: string
): Promise<void> => {
  const members = await listMembers(pool, organizationId);
  if (members.length === 0) {
    return;
  }
  await sendToStrait("PUT", membersPath(organizationId), {
    members: members.map((member) => ({
      user_id: member.userId,
      role: member.role,
    })),
  });
};

/** Ends a member's access in Strait, with every project role they hold. */
export const removeOrganizationMember = (
  organizationId: string,
  userId: string
): Promise<void> =>
  sendToStrait(
    "DELETE",
    `${membersPath(organizationId)}/${encodeURIComponent(userId)}`
  );

/** Removes everyone from Strait before the organization itself is deleted. */
export const removeAllOrganizationMembers = async (
  pool: Pool,
  organizationId: string
): Promise<void> => {
  for (const member of await listMembers(pool, organizationId)) {
    await removeOrganizationMember(organizationId, member.userId);
  }
};

/**
 * Removes a member who is about to leave, so that a failure stops them leaving
 * with their access intact. The only owner cannot leave, so nothing is sent for
 * them.
 */
export const removeLeavingMember = async (
  pool: Pool,
  organizationId: string,
  userId: string
): Promise<void> => {
  const members = await listMembers(pool, organizationId);
  const isOwner = (member: Member) =>
    member.role.split(",").includes(OWNER_ROLE);
  const leaving = members.find((member) => member.userId === userId);
  if (!leaving) {
    return;
  }
  if (isOwner(leaving) && members.filter(isOwner).length <= 1) {
    return;
  }
  await removeOrganizationMember(organizationId, userId);
};

/**
 * Tells Strait that sessions ended, so their tokens stop at once. Nothing is
 * sent when session tokens are not configured, because none were issued.
 */
export const revokeSessions = async (sessionIds: string[]): Promise<void> => {
  if (!process.env.SESSION_AUDIENCE) {
    return;
  }
  await sendToStrait("POST", "/v1/sessions/revocations", {
    session_ids: sessionIds,
  });
};

/**
 * Signs the token that stands for a signed-in session on the Strait API, or
 * returns null when session tokens are not configured. It stays on the server.
 */
export const issueSessionToken = async (current: {
  session: { id: string };
  user: {
    id: string;
    email?: string;
    name?: string;
    activeProjectId?: string | null;
  };
}): Promise<string | null> => {
  const issuer = process.env.SESSION_ISSUER;
  const audience = process.env.SESSION_AUDIENCE;
  if (!(issuer && audience && process.env.OIDC_PRIVATE_KEY_PEM)) {
    return null;
  }
  const issuedAt = Math.floor(Date.now() / 1000);
  return new SignJWT({
    sid: current.session.id,
    token_use: "session",
    email: current.user.email,
    name: current.user.name,
    // The API acts in this project when a request names none, after checking
    // that the person belongs to it.
    project_id: current.user.activeProjectId || undefined,
  })
    .setProtectedHeader({ alg: OIDC_ALGORITHM, typ: "JWT", kid: OIDC_KEY_ID })
    .setIssuer(issuer)
    .setAudience(audience)
    .setSubject(current.user.id)
    .setIssuedAt(issuedAt)
    .setExpirationTime(issuedAt + SESSION_TOKEN_TTL_SECONDS)
    .sign(await getOIDCPrivateKey());
};
