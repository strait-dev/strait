import { getAuth } from "@/lib/auth.server";
import { oauthAppsEnabled } from "@/lib/oauth-apps.server";
import {
  isRegisteredRedirect,
  redirectHost,
  scopesToShow,
} from "@/lib/oauth-consent";

export type ConsentRequest = {
  clientName: string;
  /** The host that gets the code of the person. */
  redirectHost: string;
  /** What the app gets, each shown to the person. */
  scopes: string[];
};

type StoredClient = {
  applicationType?: string | null;
  disabled?: boolean | null;
  name?: string | null;
  redirectUris?: string[] | null;
};

/** The value of a parameter that is there exactly once. */
function single(params: URLSearchParams, name: string): string | null {
  const values = params.getAll(name);
  return values.length === 1 ? (values[0] ?? null) : null;
}

/**
 * Reads what an app asks for from the query that the OAuth provider signed, and
 * the app from the database. Null when the app is not known or is off, when it
 * did not register the redirect address, or when the query is not one request.
 * The provider checks the signature of the same query when the person answers.
 */
export async function readConsentRequest(
  query: string
): Promise<ConsentRequest | null> {
  if (!oauthAppsEnabled()) {
    return null;
  }
  const params = new URLSearchParams(query);
  const clientId = single(params, "client_id");
  const redirectUri = single(params, "redirect_uri");
  const scopes = single(params, "scope")?.split(" ").filter(Boolean) ?? [];
  if (!(clientId && redirectUri && scopes.length > 0)) {
    return null;
  }
  if (params.getAll("claims").length > 1) {
    return null;
  }

  const { adapter } = await (await getAuth()).$context;
  const client = await adapter.findOne<StoredClient>({
    model: "oauthClient",
    where: [{ field: "clientId", value: clientId }],
  });
  if (
    !client ||
    client.disabled ||
    !isRegisteredRedirect(client, redirectUri)
  ) {
    return null;
  }

  try {
    return {
      clientName: client.name || "Unknown application",
      redirectHost: redirectHost(redirectUri),
      scopes: scopesToShow(scopes, params.get("claims")),
    };
  } catch {
    // The claims are not JSON.
    return null;
  }
}
