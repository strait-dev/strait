import { getAuth } from "@/lib/auth.server";
import { oauthAppsEnabled } from "@/lib/oauth-apps.server";
import { OAUTH_CORS_HEADERS } from "@/lib/oauth-scopes";

const OAUTH_SERVER_CONFIG_PATHS = new Set([
  "/.well-known/oauth-authorization-server",
  "/.well-known/oauth-authorization-server/api/auth",
]);

const OPENID_CONFIG_PATHS = new Set([
  "/.well-known/openid-configuration",
  "/api/auth/.well-known/openid-configuration",
]);

const WELL_KNOWN_PATHS = new Set([
  ...OAUTH_SERVER_CONFIG_PATHS,
  ...OPENID_CONFIG_PATHS,
]);

/** Only while apps are on: otherwise the paths answer as any unknown one. */
export function isWellKnownOAuthRequest(request: Request): boolean {
  return (
    oauthAppsEnabled() && WELL_KNOWN_PATHS.has(new URL(request.url).pathname)
  );
}

export async function handleWellKnownOAuthRequest(
  request: Request
): Promise<Response | null> {
  const url = new URL(request.url);
  if (!isWellKnownOAuthRequest(request)) {
    return null;
  }

  if (request.method === "OPTIONS") {
    return new Response(null, { status: 204, headers: OAUTH_CORS_HEADERS });
  }

  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response(JSON.stringify({ error: "method_not_allowed" }), {
      status: 405,
      headers: {
        "Content-Type": "application/json",
        Allow: "GET, HEAD, OPTIONS",
        ...OAUTH_CORS_HEADERS,
      },
    });
  }

  const auth = await getAuth();
  const api = auth.api as {
    getOAuthServerConfig?: () => Promise<unknown>;
    getOpenIdConfig?: () => Promise<unknown>;
  };
  const data = OAUTH_SERVER_CONFIG_PATHS.has(url.pathname)
    ? await api.getOAuthServerConfig?.()
    : await api.getOpenIdConfig?.();

  if (!data) {
    return new Response(JSON.stringify({ error: "not_found" }), {
      status: 404,
      headers: { "Content-Type": "application/json", ...OAUTH_CORS_HEADERS },
    });
  }

  return new Response(request.method === "HEAD" ? null : JSON.stringify(data), {
    headers: {
      "Content-Type": "application/json",
      ...OAUTH_CORS_HEADERS,
    },
  });
}
