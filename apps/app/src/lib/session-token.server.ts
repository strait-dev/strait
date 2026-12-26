/**
 * The short-lived token that stands for a signed-in session on the Strait API.
 * It stays on the server: no response, page, URL or log carries it.
 *
 * A token is signed for each call and kept nowhere, so none can expire between
 * two calls or reach another person.
 */
import { SignJWT } from "jose";
import { OIDC_ALGORITHM, OIDC_KEY_ID } from "@/lib/oauth-scopes";
import { getOIDCPrivateKey } from "@/lib/oidc-key.server";

/** The longest the Strait API accepts a session token for. */
const SESSION_TOKEN_TTL_SECONDS = 300;

export type SignedInSession = {
  session: { id: string; expiresAt: Date | string };
  user: {
    id: string;
    email?: string;
    name?: string;
    activeProjectId?: string | null;
  };
};

/**
 * Signs the token of a session. It throws when session tokens are not
 * configured: there is no other way to call the API for a person.
 */
export const issueSessionToken = async (
  current: SignedInSession
): Promise<string> => {
  const issuer = process.env.SESSION_ISSUER;
  const audience = process.env.SESSION_AUDIENCE;
  if (!(issuer && audience && process.env.OIDC_PRIVATE_KEY_PEM)) {
    throw new Error(
      "Session tokens are not configured: set SESSION_ISSUER, SESSION_AUDIENCE and OIDC_PRIVATE_KEY_PEM"
    );
  }
  const issuedAt = Math.floor(Date.now() / 1000);
  const sessionEnd = Math.floor(
    new Date(current.session.expiresAt).getTime() / 1000
  );
  // Also false for a date that cannot be read.
  if (!(sessionEnd > issuedAt)) {
    throw new Error("The session has expired");
  }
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
    .setExpirationTime(
      Math.min(issuedAt + SESSION_TOKEN_TTL_SECONDS, sessionEnd)
    )
    .sign(await getOIDCPrivateKey());
};
