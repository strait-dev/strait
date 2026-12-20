import { oauthAppsEnabled } from "@/lib/oauth-apps.server";
import { OAUTH_API_CORS_HEADERS } from "@/lib/oauth-scopes";
import { getAuth } from "./auth.server";

const OAUTH_CORS_PATHS = [
  "/api/auth/oauth2/token",
  "/api/auth/oauth2/register",
  "/api/auth/oauth2/revoke",
  "/api/auth/oauth2/userinfo",
];

/** The key set is for the session tokens too, the other paths only for apps. */
function needsCors(request: Request): boolean {
  const { pathname } = new URL(request.url);
  return (
    pathname === "/api/auth/jwks" ||
    (oauthAppsEnabled() && OAUTH_CORS_PATHS.includes(pathname))
  );
}

export const handler = async (request: Request): Promise<Response> => {
  if (request.method === "OPTIONS" && needsCors(request)) {
    return new Response(null, { status: 204, headers: OAUTH_API_CORS_HEADERS });
  }

  const response = await (await getAuth()).handler(request);

  if (needsCors(request)) {
    const headers = new Headers(response.headers);
    for (const [key, value] of Object.entries(OAUTH_API_CORS_HEADERS)) {
      headers.set(key, value);
    }
    return new Response(response.body, {
      status: response.status,
      statusText: response.statusText,
      headers,
    });
  }

  return response;
};
