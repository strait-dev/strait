/**
 * Other apps that a person lets into their account through the OAuth provider
 * of the dashboard. They are off unless OAUTH_APPS_ENABLED is "true", because
 * the Strait API takes none of their tokens yet.
 */
import { createHash } from "node:crypto";
import type { Where } from "better-auth";
import { APIError } from "better-auth/api";

type Query = { model: string; where: Where[] };

/** The calls of the Better Auth adapter that this module makes. */
type Tables = {
  findOne<T>(query: Query): Promise<T | null>;
  findMany<T>(query: Query): Promise<T[]>;
  updateMany(
    query: Query & { update: Record<string, unknown> }
  ): Promise<number>;
  deleteMany(query: Query): Promise<number>;
};
type Adapter = Tables & {
  transaction<R>(work: (trx: Tables) => Promise<R>): Promise<R>;
};

export const oauthAppsEnabled = (): boolean =>
  process.env.OAUTH_APPS_ENABLED === "true";

/**
 * The provider without its routes, hooks and limits, so that each of its
 * paths answers as one that does not exist. Its tables and its session hooks
 * stay: a person can still end the access that an app got before.
 */
export const withoutRoutes = <Plugin extends object>(
  provider: Plugin
): Plugin =>
  ({
    ...provider,
    endpoints: {},
    hooks: undefined,
    onRequest: undefined,
    rateLimit: undefined,
  }) as Plugin;

const byPersonAndApp = (userId: string, clientId: string) => [
  { field: "userId", value: userId },
  { field: "clientId", value: clientId },
];

/**
 * Ends what one app has from one person: the consent, every access token and
 * every refresh token, in one transaction. The consent goes first, and its
 * delete holds the row that `requireConsent` waits for.
 */
const endAccess = (adapter: Adapter, userId: string, clientId: string) =>
  adapter.transaction(async (trx) => {
    const where = byPersonAndApp(userId, clientId);
    await trx.deleteMany({ model: "oauthConsent", where });
    await trx.deleteMany({ model: "oauthAccessToken", where });
    await trx.deleteMany({ model: "oauthRefreshToken", where });
  });

export type AppConsent = {
  id: string;
  clientId: string;
  clientName: string;
  scopes: string[];
  createdAt: string;
};

/** The apps that a person let in, with their names. */
export const listAppConsents = async (
  adapter: Adapter,
  userId: string
): Promise<AppConsent[]> => {
  const consents = await adapter.findMany<{
    id: string;
    clientId: string;
    scopes: string[];
    createdAt: Date;
  }>({ model: "oauthConsent", where: [{ field: "userId", value: userId }] });
  const clientIds = [...new Set(consents.map(({ clientId }) => clientId))];
  const clients =
    clientIds.length === 0
      ? []
      : await adapter.findMany<{ clientId: string; name?: string | null }>({
          model: "oauthClient",
          where: [{ field: "clientId", operator: "in", value: clientIds }],
        });
  const names = new Map(clients.map(({ clientId, name }) => [clientId, name]));
  return consents.map((consent) => ({
    id: consent.id,
    clientId: consent.clientId,
    clientName: names.get(consent.clientId) || "Unknown application",
    scopes: consent.scopes,
    createdAt: new Date(consent.createdAt).toISOString(),
  }));
};

/** Ends the access of the app of one consent of the person. */
export const revokeAppConsent = async (
  adapter: Adapter,
  userId: string,
  consentId: string
): Promise<void> => {
  const consent = await adapter.findOne<{ clientId: string }>({
    model: "oauthConsent",
    where: [
      { field: "id", value: consentId },
      { field: "userId", value: userId },
    ],
  });
  if (!consent) {
    throw new Error("Authorized app not found");
  }
  await endAccess(adapter, userId, consent.clientId);
};

type TokenRow = { userId?: string | null; clientId: string };

/** The provider stores the SHA-256 of a token, in base64url. */
const storedToken = (token: string) =>
  createHash("sha256").update(token).digest("base64url");

/**
 * Refuses tokens that were made for a person who no longer lets the app in:
 * from a code or a refresh token issued before a revoke, or made while one ran.
 * The update changes nothing and holds the consent until the answer, so a
 * revoke either waits for it and then ends the new tokens, or comes first and
 * the tokens are refused here.
 */
export const requireConsent = async (
  adapter: Adapter,
  returned: unknown
): Promise<void> => {
  const accessToken = (returned as { access_token?: unknown } | null)
    ?.access_token;
  if (typeof accessToken !== "string") {
    return;
  }
  const row = await adapter.findOne<TokenRow>({
    model: "oauthAccessToken",
    where: [{ field: "token", value: storedToken(accessToken) }],
  });
  if (row && !row.userId) {
    // A token of the app itself (client credentials), with no person.
    return;
  }
  if (row?.userId) {
    const held = await adapter.updateMany({
      model: "oauthConsent",
      where: byPersonAndApp(row.userId, row.clientId),
      update: { clientId: row.clientId },
    });
    if (held > 0) {
      return;
    }
    await endAccess(adapter, row.userId, row.clientId);
  }
  throw new APIError("BAD_REQUEST", {
    error: "invalid_grant",
    error_description: "the person no longer lets this app in",
  });
};
