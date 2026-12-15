/**
 * Better Auth server configuration and lazy singletons.
 *
 * **Important: Deferred initialization pattern.**
 * Every constructor that reads an env var is wrapped in a lazy getter so test
 * and production processes can inject environment before the first request.
 *
 * This module exports {@link getAuth} and {@link getAuthPool} as the primary
 * entry points. Both are lazily initialized on first call.
 *
 * @see https://www.better-auth.com/docs/introduction (Better Auth docs)
 * @see https://www.better-auth.com/docs/concepts/database (Database adapters)
 */
import "reflect-metadata";
import { oauthProvider } from "@better-auth/oauth-provider";
import { passkey } from "@better-auth/passkey";
import { betterAuth } from "better-auth";
import { createAuthMiddleware, getSessionFromCtx } from "better-auth/api";
import {
  jwt,
  magicLink,
  oneTap,
  organization,
  twoFactor,
} from "better-auth/plugins";
import { tanstackStartCookies } from "better-auth/tanstack-start";
import { SignJWT } from "jose";
import { Pool as PgPool, type Pool } from "pg";
import {
  confirmAccountEmail,
  magicLinkEmail,
  organizationInviteEmail,
  resetPasswordEmail,
} from "@/lib/emails";
import {
  ALL_OAUTH_SCOPES,
  DEFAULT_REGISTRATION_SCOPES,
  OAUTH_CONSENT_PAGE,
  OAUTH_LOGIN_PAGE,
  OIDC_ALGORITHM,
  OIDC_KEY_ID,
  STRAIT_API_SCOPES,
} from "@/lib/oauth-scopes";
import { getOIDCPrivateKey } from "@/lib/oidc-key.server";
import { ensureProjectAdminRole } from "@/lib/project-roles.server";
import { sendEmail } from "@/lib/resend.server";
import { captureException } from "@/lib/sentry";
import {
  removeAllOrganizationMembers,
  removeLeavingMember,
  removeOrganizationMember,
  revokeSessions,
  syncOrganizationMembers,
} from "@/lib/strait-access.server";

/**
 * Resolve the auth database connection string.
 */
export const getAuthConnectionString = (): string =>
  process.env.AUTH_DATABASE_URL ?? "";

/**
 * Lazily initialized PostgreSQL connection pool for the auth database.
 */
let authPool: Pool | null = null;

export const getAuthPool = (): Pool => {
  if (!authPool) {
    authPool = new PgPool({
      connectionString: getAuthConnectionString(),
    });
  }
  return authPool;
};

/**
 * Sends a membership addition on to Strait. A failure is reported and not
 * thrown: the person gets no access until the next sync, which is the safe side.
 */
const reportMemberSync = async (
  pool: Pool,
  organizationId: string
): Promise<void> => {
  try {
    await syncOrganizationMembers(pool, organizationId);
  } catch (error) {
    console.error("Failed to sync organization members", organizationId, error);
    captureException(error, {
      tags: { feature: "access", action: "sync_members" },
      extra: { organizationId },
    });
  }
};

const DEFAULT_PROJECT_NAME = "Default project";

const createDefaultProject = async (
  pool: Pool,
  user: { id: string },
  orgId: string
): Promise<void> => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS project (
      id TEXT PRIMARY KEY DEFAULT gen_random_uuid()::text,
      organization_id TEXT NOT NULL,
      name TEXT NOT NULL,
      slug TEXT NOT NULL,
      description TEXT DEFAULT '',
      created_by TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      UNIQUE(organization_id, slug)
    )
  `);

  const insertProject = (id: string, slug: string) =>
    pool.query(
      `INSERT INTO project (id, organization_id, name, slug, created_by)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT DO NOTHING`,
      [id, orgId, DEFAULT_PROJECT_NAME, slug, user.id]
    );

  const apiUrl = process.env.STRAIT_API_URL || "http://localhost:8080";
  const secret = process.env.INTERNAL_SECRET;
  if (!secret) {
    const localId = crypto.randomUUID();
    await insertProject(localId, `project-${localId.slice(0, 8)}`);
    return;
  }

  // The Go service owns the project id and slug, so it is created first.
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 5000);
  try {
    const response = await fetch(`${apiUrl}/v1/projects`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Internal-Secret": secret,
      },
      body: JSON.stringify({
        org_id: orgId,
        name: DEFAULT_PROJECT_NAME,
      }),
      signal: controller.signal,
    });
    if (!response.ok) {
      throw new Error(
        `default project sync failed with status ${response.status}`
      );
    }
    const created = (await response.json()) as { id: string; slug: string };
    await insertProject(created.id, created.slug);
    await ensureProjectAdminRole({
      projectId: created.id,
      userId: user.id,
      orgRole: "owner",
    });
    await pool.query(`UPDATE "user" SET "activeProjectId" = $1 WHERE id = $2`, [
      created.id,
      user.id,
    ]);
  } finally {
    clearTimeout(timeout);
  }
};

/**
 * Build the Better Auth configuration.
 *
 * This is called lazily on the first request via {@link getAuth} because
 * the config tree reads from deployment env.
 *
 * Handles: authentication, sessions, organizations.
 *
 * Supported auth methods:
 * - Email/password
 * - Magic link (via Resend)
 * - Passkey (WebAuthn)
 * - Google One Tap
 * - Google OAuth
 * - GitHub OAuth
 */
const createAuth = () => {
  const pool = getAuthPool();
  const googleClientId = process.env.GOOGLE_CLIENT_ID;
  const googleClientSecret = process.env.GOOGLE_CLIENT_SECRET;
  const githubClientId = process.env.GITHUB_CLIENT_ID;
  const githubClientSecret = process.env.GITHUB_CLIENT_SECRET;
  const hasGoogleOAuth = !!(googleClientId && googleClientSecret);
  const hasGithubOAuth = !!(githubClientId && githubClientSecret);

  return betterAuth({
    database: pool,
    baseURL: process.env.BETTER_AUTH_URL,
    secret: process.env.BETTER_AUTH_SECRET,
    disabledPaths: ["/token"],
    emailAndPassword: {
      enabled: true,
      requireEmailVerification: true,
      revokeSessionsOnPasswordReset: true,
      sendResetPassword: async ({ user, url }) => {
        const { html, text } = resetPasswordEmail({ name: user.name, url });
        await sendEmail({
          to: user.email,
          subject: "Reset your Strait password",
          html,
          text,
        });
      },
    },
    emailVerification: {
      sendOnSignUp: true,
      sendVerificationEmail: async ({ user, url }) => {
        const { html, text } = confirmAccountEmail({ name: user.name, url });
        await sendEmail({
          to: user.email,
          subject: "Verify your email for Strait",
          html,
          text,
        });
      },
    },
    advanced: {
      ipAddress: {
        // server.ts replaces this header with the socket peer address and
        // strips any client-supplied value before Better Auth sees it.
        ipAddressHeaders: ["x-strait-client-ip"],
      },
      database: {
        // Unit tests construct the auth instance against a stub pool with no
        // tables; every real environment still validates the migrated schema.
        validateSchema: process.env.NODE_ENV !== "test",
      },
    },
    rateLimit: {
      enabled: process.env.NODE_ENV === "production",
      window: 10,
      max: 100,
    },
    account: {
      // Store OAuth state in an encrypted cookie instead of the database.
      // This avoids an extra database round trip during the OAuth callback.
      storeStateStrategy: "cookie",
      accountLinking: {
        enabled: true,
        trustedProviders: ["google", "github"],
      },
    },
    socialProviders: {
      ...(hasGoogleOAuth
        ? {
            google: {
              clientId: googleClientId,
              clientSecret: googleClientSecret,
            },
          }
        : {}),
      ...(hasGithubOAuth
        ? {
            github: {
              clientId: githubClientId,
              clientSecret: githubClientSecret,
            },
          }
        : {}),
    },
    plugins: [
      organization({
        allowUserToCreateOrganization: true,
        organizationHooks: {
          afterCreateOrganization: async ({ organization: created }) => {
            await reportMemberSync(pool, created.id);
          },
          afterAddMember: async ({ organization: joined }) => {
            await reportMemberSync(pool, joined.id);
          },
          afterAcceptInvitation: async ({ organization: joined }) => {
            await reportMemberSync(pool, joined.id);
          },
          // A role change may lower access, so a failure is thrown for the
          // caller to retry.
          afterUpdateMemberRole: async ({ organization: changed }) => {
            await syncOrganizationMembers(pool, changed.id);
          },
          // Strait is told first: a removal that cannot be sent does not happen.
          beforeRemoveMember: async ({ member, organization: left }) => {
            await removeOrganizationMember(left.id, member.userId);
          },
          beforeDeleteOrganization: async ({ organization: deleted }) => {
            await removeAllOrganizationMembers(pool, deleted.id);
          },
        },
        sendInvitationEmail: async (data) => {
          const inviteLink = `${process.env.BETTER_AUTH_URL}/invitation/${data.id}`;
          const { html, text } = organizationInviteEmail({
            name: data.inviter.user.name,
            orgName: data.organization.name,
            inviteLink,
          });
          await sendEmail({
            to: data.email,
            subject: `You've been invited to ${data.organization.name}`,
            html,
            text,
          });
        },
      }),
      magicLink({
        sendMagicLink: async ({ email, url }) => {
          const { html, text } = magicLinkEmail({ email, url });
          await sendEmail({
            to: email,
            subject: "Sign in to Strait",
            html,
            text,
          });
        },
      }),
      passkey({
        rpID: new URL(process.env.BETTER_AUTH_URL ?? "http://localhost:5173")
          .hostname,
        rpName: "Strait",
        origin: process.env.BETTER_AUTH_URL ?? "http://localhost:5173",
      }),
      ...(hasGoogleOAuth ? [oneTap()] : []),
      twoFactor(),
      jwt({
        jwks: {
          keyPairConfig: { alg: OIDC_ALGORITHM },
          // Point to our own JWKS endpoint so the Go service can fetch
          // the public key dynamically if needed.
          remoteUrl: `${process.env.BETTER_AUTH_URL ?? "http://localhost:5173"}/api/auth/jwks`,
        },
        jwt: {
          issuer: process.env.OIDC_ISSUER,
          audience: process.env.OIDC_AUDIENCE,
          // Custom sign function: signs with the RSA private key from env
          // instead of the auto-generated key pair in the database. This
          // ensures the Go OIDC verifier (which holds the matching public
          // key) can validate all tokens.
          sign: process.env.OIDC_PRIVATE_KEY_PEM
            ? async (payload) => {
                const privateKey = await getOIDCPrivateKey();
                return new SignJWT(payload)
                  .setProtectedHeader({
                    alg: OIDC_ALGORITHM,
                    typ: "JWT",
                    kid: OIDC_KEY_ID,
                  })
                  .sign(privateKey);
              }
            : undefined,
        },
      }),
      oauthProvider({
        loginPage: OAUTH_LOGIN_PAGE,
        consentPage: OAUTH_CONSENT_PAGE,
        // List of valid audiences for JWT access tokens. Without this, the
        // plugin issues opaque tokens instead of JWTs. The Go OIDC verifier
        // expects JWTs signed with RS256.
        validAudiences: process.env.OIDC_AUDIENCE
          ? [process.env.OIDC_AUDIENCE]
          : undefined,
        scopes: [...ALL_OAUTH_SCOPES],
        allowDynamicClientRegistration: true,
        // allowUnauthenticatedClientRegistration is intentionally omitted (default: false).
        // Allowing it lets any party register an OAuth client with an arbitrary redirect_uri,
        // enabling authorization-code phishing. All client registration requires a session.
        clientRegistrationClientSecretExpiration: 60 * 60 * 24 * 90, // 90 days in seconds
        clientRegistrationDefaultScopes: [...DEFAULT_REGISTRATION_SCOPES],
        clientRegistrationAllowedScopes: [...STRAIT_API_SCOPES],
        accessTokenExpiresIn: 900, // 15 minutes, short-lived for security
        refreshTokenExpiresIn: 2_592_000, // 30 days
        codeExpiresIn: 600, // 10 minutes
        rateLimit: {
          token: { window: 60, max: 20 },
          authorize: { window: 60, max: 30 },
          register: { window: 60, max: 5 },
          revoke: { window: 60, max: 30 },
          userinfo: { window: 60, max: 60 },
          introspect: { window: 60, max: 100 },
        },
        silenceWarnings: {
          oauthAuthServerConfig: true,
          openidConfig: true,
        },
      }),
      // SSO is not offered. Keep the Better Auth SSO plugin disabled until
      // product status changes and its ESM issue is resolved.
      // See https://github.com/better-auth/better-auth/issues/8620.
      tanstackStartCookies(),
    ],
    databaseHooks: {
      user: {
        create: {
          after: async (user) => {
            // Auto-create a workspace (organization) for every new user.
            // This ensures users always have an org for project creation,
            // without requiring an onboarding step.
            try {
              const workspaceName = user.name
                ? `${user.name}'s Workspace`
                : "My workspace";
              const slug = `ws-${crypto.randomUUID().replace(/-/g, "").slice(0, 12)}`;

              // Server-side call: pass userId directly (no session headers needed).
              const org = await (await getAuth()).api.createOrganization({
                body: { name: workspaceName, slug, userId: user.id },
              });

              if (org) {
                await pool.query(
                  `UPDATE "user" SET "defaultOrganizationId" = $1 WHERE id = $2`,
                  [org.id, user.id]
                );

                // Auto-create a default project so the user lands on a
                // ready-to-use dashboard instead of an empty "Create project" screen.
                try {
                  await createDefaultProject(pool, user, org.id);
                } catch (projectErr) {
                  console.error(
                    "Failed to auto-create default project for user",
                    user.id,
                    projectErr
                  );
                  captureException(projectErr, {
                    tags: {
                      feature: "onboarding",
                      action: "create_default_project",
                    },
                    extra: { userId: user.id, organizationId: org.id },
                  });
                }
              }
            } catch (err) {
              console.error(
                "Failed to auto-create workspace for user",
                user.id,
                err
              );
              // A user reaching this branch has no organization; surface it so
              // it can be reconciled rather than failing silently.
              captureException(err, {
                tags: { feature: "onboarding", action: "create_workspace" },
                extra: { userId: user.id },
              });
            }
          },
        },
      },
      session: {
        delete: {
          // Runs for sign-out and every kind of revocation, once per session.
          before: async (session) => {
            await revokeSessions([session.id]);
          },
        },
        create: {
          before: async (session) => {
            const result = await pool.query<{
              defaultOrganizationId: string | null;
            }>(`SELECT "defaultOrganizationId" FROM "user" WHERE id = $1`, [
              session.userId,
            ]);
            const defaultOrgId = result.rows[0]?.defaultOrganizationId;
            if (typeof defaultOrgId === "string" && defaultOrgId) {
              return {
                data: {
                  ...session,
                  activeOrganizationId: defaultOrgId,
                },
              };
            }
            return { data: session };
          },
        },
      },
    },
    // Leaving an organization has no organization hook.
    hooks: {
      before: createAuthMiddleware(async (ctx) => {
        if (ctx.path !== "/organization/leave") {
          return;
        }
        const current = await getSessionFromCtx(ctx);
        const organizationId = ctx.body?.organizationId;
        if (current && typeof organizationId === "string") {
          await removeLeavingMember(pool, organizationId, current.user.id);
        }
      }),
      after: createAuthMiddleware(async (ctx) => {
        const organizationId = ctx.body?.organizationId;
        if (
          ctx.path === "/organization/leave" &&
          typeof organizationId === "string"
        ) {
          await reportMemberSync(pool, organizationId);
        }
      }),
    },
    user: {
      changeEmail: {
        enabled: true,
      },
      additionalFields: {
        defaultOrganizationId: {
          type: "string",
          required: false,
          input: false,
        },
        activeProjectId: {
          type: "string",
          required: false,
          input: false,
        },
      },
    },
  });
};

type AuthInstance = ReturnType<typeof createAuth>;

let _auth: AuthInstance | null = null;

/**
 * Returns the Better Auth singleton, initializing it on first call.
 *
 * Callers must `await` the result for backwards compatibility.
 *
 * @see https://www.better-auth.com/docs/introduction
 */
export const getAuth = (): Promise<AuthInstance> => {
  if (!_auth) {
    _auth = createAuth();
  }
  return Promise.resolve(_auth);
};
