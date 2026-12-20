import { createFileRoute } from "@tanstack/react-router";
import { OAUTH_CORS_HEADERS } from "@/lib/oauth-scopes";
import { getOIDCPublicJWK } from "@/lib/oidc-key.server";
import { captureException } from "@/lib/sentry";

export const Route = createFileRoute("/api/auth/jwks")({
  server: {
    handlers: {
      GET: () => {
        try {
          const publicJwk = getOIDCPublicJWK();
          return Response.json(
            { keys: publicJwk ? [publicJwk] : [] },
            { headers: OAUTH_CORS_HEADERS }
          );
        } catch (err) {
          captureException(err, { tags: { feature: "oauth", action: "jwks" } });
          return Response.json({ keys: [] }, { status: 500 });
        }
      },
      OPTIONS: () =>
        new Response(null, { status: 204, headers: OAUTH_CORS_HEADERS }),
    },
  },
});
