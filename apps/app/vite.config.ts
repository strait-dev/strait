import { fileURLToPath } from "node:url";
import { sentryTanstackStart } from "@sentry/tanstackstart-react/vite";
import tailwindcss from "@tailwindcss/vite";
import { devtools } from "@tanstack/devtools-vite";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import viteReact from "@vitejs/plugin-react";
import { nitro } from "nitro/vite";
import type { Plugin } from "vite";
import { defineConfig } from "vite";
import { ngrok } from "vite-plugin-ngrok";
import { resolveSentryRelease } from "./scripts/sentry-release";

const enableNgrok =
  process.env.ENABLE_NGROK === "1" && !process.env.DISABLE_NGROK;

const emitSourcemapsForSentry = process.env.SENTRY_UPLOAD_SOURCEMAPS === "true";

const sentryRelease = maybeResolveSentryRelease(process.env);

function maybeResolveSentryRelease(env: NodeJS.ProcessEnv): string | undefined {
  try {
    return resolveSentryRelease(env);
  } catch {
    return;
  }
}

/** Packages of every page that import nothing of the app. They change less often, so a browser keeps them for longer. */
const FRAMEWORK =
  /\/node_modules\/(react|react-dom|scheduler|use-sync-external-store|seroval|seroval-plugins|zod|sonner|cn|@tanstack\/(history|router-core|react-router|query-core|react-query|store|react-store))\//;

/** What the sign-in pages share with the dashboard, mostly the controls of a form. */
const SIGN_IN_SHARED =
  /\/node_modules\/(@tanstack\/react-form\/|@setluca\/ui\/dist\/components\/(field|input|label|separator)\.js)|\/src\/(components\/common\/brand-logo|lib\/(form-errors|utm))\.tsx?/;

/** The sidebar and the header, which are the lazy half of the layout of `/app`. */
const SHELL = /\/src\/routes\/app\/layout\.tsx\?tsr-split=component/;

/**
 * Sentry traces the middlewares of the server functions. In the browser its
 * wrapper does nothing, but it would bring the whole SDK into every page.
 */
const traceMiddlewareOnServerOnly = (plugin: Plugin): Plugin =>
  plugin.name === "sentry-tanstack-middleware-auto-instrument"
    ? { ...plugin, applyToEnvironment: ({ name }) => name !== "client" }
    : plugin;

/**
 * Vite plugin that serves OAuth well-known metadata by calling the Better Auth API
 * programmatically. TanStack Start's file router ignores dot-prefixed
 * directories, so these must be handled as server middleware.
 */
function wellKnownOAuthPlugin(): Plugin {
  const oauthServerConfigPaths = new Set([
    "/.well-known/oauth-authorization-server",
    "/.well-known/oauth-authorization-server/api/auth",
  ]);
  const openIdConfigPaths = new Set([
    "/.well-known/openid-configuration",
    "/api/auth/.well-known/openid-configuration",
  ]);

  return {
    name: "well-known-oauth",
    configureServer(server) {
      server.middlewares.use(async (req, res, next) => {
        const path = req.url?.split("?")[0] ?? "";
        if (
          !(oauthServerConfigPaths.has(path) || openIdConfigPaths.has(path))
        ) {
          return next();
        }

        try {
          // Dynamic import to avoid loading auth.server.ts at Vite config time
          const { getAuth } = await server.ssrLoadModule(
            "/src/lib/auth.server.ts"
          );
          const auth = await getAuth();

          const data = oauthServerConfigPaths.has(path)
            ? await auth.api.getOAuthServerConfig()
            : await auth.api.getOpenIdConfig();

          res.writeHead(200, {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, OPTIONS",
            "Cache-Control": "public, max-age=3600",
          });
          res.end(JSON.stringify(data));
        } catch (err) {
          console.error("Failed to serve well-known metadata:", err);
          res.writeHead(500, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "internal_error" }));
        }
      });
    },
  };
}

export default defineConfig(({ command }) => {
  return {
    resolve: {
      alias: {
        "decimal.js-light": fileURLToPath(
          new URL(
            "../../node_modules/.bun/decimal.js-light@2.5.1/node_modules/decimal.js-light/decimal.mjs",
            import.meta.url
          )
        ),
        eventemitter3: fileURLToPath(
          new URL(
            "../../node_modules/.bun/eventemitter3@5.0.4/node_modules/eventemitter3/index.mjs",
            import.meta.url
          )
        ),
        shiki: fileURLToPath(
          new URL("./src/lib/no-highlighter.ts", import.meta.url)
        ),
        "react-is": fileURLToPath(
          new URL("./src/lib/react-is.ts", import.meta.url)
        ),
        "es-toolkit/compat/get": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-get.ts", import.meta.url)
        ),
        "es-toolkit/compat/isPlainObject": fileURLToPath(
          new URL(
            "./src/lib/es-toolkit-compat-is-plain-object.ts",
            import.meta.url
          )
        ),
        "es-toolkit/compat/last": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-last.ts", import.meta.url)
        ),
        "es-toolkit/compat/maxBy": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-max-by.ts", import.meta.url)
        ),
        "es-toolkit/compat/minBy": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-min-by.ts", import.meta.url)
        ),
        "es-toolkit/compat/omit": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-omit.ts", import.meta.url)
        ),
        "es-toolkit/compat/range": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-range.ts", import.meta.url)
        ),
        "es-toolkit/compat/sortBy": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-sort-by.ts", import.meta.url)
        ),
        "es-toolkit/compat/sumBy": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-sum-by.ts", import.meta.url)
        ),
        "es-toolkit/compat/throttle": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-throttle.ts", import.meta.url)
        ),
        "es-toolkit/compat/uniqBy": fileURLToPath(
          new URL("./src/lib/es-toolkit-compat-uniq-by.ts", import.meta.url)
        ),
        "use-sync-external-store/with-selector": fileURLToPath(
          new URL(
            "./src/lib/use-sync-external-store-with-selector.ts",
            import.meta.url
          )
        ),
        "use-sync-external-store/with-selector.js": fileURLToPath(
          new URL(
            "./src/lib/use-sync-external-store-with-selector.ts",
            import.meta.url
          )
        ),
      },
      tsconfigPaths: true,
    },
    plugins: [
      wellKnownOAuthPlugin(),
      ...(command === "serve" ? [devtools()] : []),
      tailwindcss(),
      tanstackStart({
        router: {
          routeToken: "layout",
        },
        srcDirectory: "src",
      }),
      nitro({
        preset: "node-server",
        // The server does not compress by itself. It sends these copies.
        compressPublicAssets: { brotli: true, gzip: true },
      }),
      viteReact(),
      sentryTanstackStart({
        org: process.env.SENTRY_ORG,
        project: process.env.SENTRY_PROJECT,
        authToken: process.env.SENTRY_AUTH_TOKEN,
        ...(sentryRelease
          ? {
              release: {
                name: sentryRelease,
                inject: true,
                create: false,
                finalize: false,
              },
            }
          : {}),
      }).map(traceMiddlewareOnServerOnly),
      ...(enableNgrok ? [ngrok()] : []),
    ],
    optimizeDeps: {
      entries: ["src/**/*.{ts,tsx}", "!src/**/*.test.{ts,tsx}"],
      include: [
        "@hugeicons/react",
        "defu",
        "jose/errors",
        "use-sync-external-store/shim",
        "use-sync-external-store/shim/with-selector",
      ],
      exclude: [
        // Keep the design-system package out of Vite's prebundle cache. Its
        // many subpath exports can otherwise be invalidated mid-reload in dev.
        "@setluca/ui",
        "@electric-sql/pglite",
        "drizzle-orm/pglite",
      ],
    },
    build: {
      sourcemap: emitSourcemapsForSentry,
      // An image build once froze while it measured the compressed sizes, which only the build log shows.
      reportCompressedSize: false,
      rollupOptions: {
        // Externalize PGlite and test-only dependencies to prevent bundling
        // PGlite is a 20MB in-memory PostgreSQL used only for API tests
        external: [
          "@electric-sql/pglite",
          "drizzle-orm/pglite",
          "drizzle-orm/pglite/migrator",
        ],
      },
    },
    environments: {
      client: {
        build: {
          rolldownOptions: {
            output: {
              // Without these groups each page starts with more than a hundred
              // small files. Each group takes what its modules import as well,
              // so the two files never import each other in a circle.
              codeSplitting: {
                groups: [
                  { name: "framework", test: FRAMEWORK, priority: 4 },
                  { name: "start", test: "/src/router.tsx", priority: 3 },
                  { name: "forms", test: SIGN_IN_SHARED, priority: 2 },
                  { name: "shell", test: SHELL, priority: 1 },
                ],
              },
            },
          },
        },
      },
    },
    server: {
      port: 5173,
      host: "localhost",
      strictPort: true,
    },
  };
});
