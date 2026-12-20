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
import { publicId } from "@/lib/public-id";
import "reflect-metadata";
import { oauthProvider } from "@better-auth/oauth-provider";
import { passkey } from "@better-auth/passkey";
import { betterAuth } from "better-auth";
import {
  APIError,
  createAuthMiddleware,
  getSessionFromCtx,
  isAPIError,
} from "better-auth/api";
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
  newPasswordPage,
  proveEmail,
  proveMagicLinkEmail,
  readSignUp,
  rememberSignUp,
} from "@/lib/email-proof.server";
import {
  confirmAccountEmail,
  magicLinkEmail,
  organizationInviteEmail,
  resetPasswordEmail,
} from "@/lib/emails";
import {
  createFirstProject,
  hasInstanceAccess,
} from "@/lib/instance-api.server";
import {
  oauthAppsEnabled,
  requireConsent,
  withoutRoutes,
} from "@/lib/oauth-apps.server";
import {
  ALL_OAUTH_SCOPES,
  DEFAULT_REGISTRATION_SCOPES,
  OAUTH_CONSENT_PAGE,
  OIDC_ALGORITHM,
  OIDC_KEY_ID,
  STRAIT_API_SCOPES,
} from "@/lib/oauth-scopes";
import { getOIDCPrivateKey } from "@/lib/oidc-key.server";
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
 * Sends the members on to Strait after a change that is already done. A failure
 * is reported and not thrown, and the sync is tried again later.
 */
const reportMemberSync = async (
  pool: Pool,
  organizationId: string,
  former?: string[]
): Promise<void> => {
  try {
    await syncOrganizationMembers(pool, organizationId, former);
  } catch (error) {
    console.error("Failed to sync organization members", organizationId, error);
    captureException(error, {
      tags: { feature: "access", action: "sync_members" },
      extra: { organizationId },
    });
  }
};

/** The OAuth provider, with its routes only when other apps are on. */
const oauthApps = <Options extends Parameters<typeof oauthProvider>[0]>(
  options: Options
) => {
  const provider = oauthProvider(options);
  return oauthAppsEnabled() ? provider : withoutRoutes(provider);
};

/** The roles a person can be invited with, one at a time. */
const INVITATION_ROLES = new Set(["owner", "admin", "member"]);

/**
 * Paths of Better Auth that answer 404. The server code of the dashboard can
 * still call the same functions through `auth.api`.
 */
const CLOSED_PATHS = [
  // A token for the API never goes to a browser.
  "/token",
  // Nor does a token of Google or GitHub, and no page needs one.
  "/get-access-token",
  "/refresh-token",
  // The dashboard has its own list, without the tokens of the sessions.
  "/list-sessions",
  // The dashboard asks for the code of the email, and ends the projects first.
  "/organization/delete",
];

/** While apps are on: it ends the consent and leaves the tokens, and the dashboard ends both. */
const closedPaths = () =>
  oauthAppsEnabled()
    ? [...CLOSED_PATHS, "/oauth2/delete-consent"]
    : CLOSED_PATHS;

const MAGIC_LINK = "/magic-link/verify";
/** The links in a mail that prove who owns an email. */
const EMAIL_LINKS = new Set(["/verify-email", MAGIC_LINK]);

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

  if (!hasInstanceAccess()) {
    const localId = crypto.randomUUID();
    await insertProject(localId, `project-${localId.slice(0, 8)}`);
    return;
  }

  // The Go service owns the project id and slug, so it is created first.
  const created = await createFirstProject(
    orgId,
    DEFAULT_PROJECT_NAME,
    user.id
  );
  await insertProject(created.id, created.slug);
  await pool.query(`UPDATE "user" SET "activeProjectId" = $1 WHERE id = $2`, [
    created.id,
    user.id,
  ]);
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
  /** The members of an organization while it is being deleted. */
  const formerMembers = new Map<string, string[]>();

  return betterAuth({
    database: pool,
    baseURL: process.env.BETTER_AUTH_URL,
    secret: process.env.BETTER_AUTH_SECRET,
    disabledPaths: closedPaths(),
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
      beforeEmailVerification: async (user, request) => {
        const context = await (await getAuth()).$context;
        await proveEmail(context, user.id, request);
      },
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
        // No provider is trusted by its name. A sign-in joins the account with
        // the same email only when the provider and the dashboard have both
        // verified that email.
        requireLocalEmailVerified: true,
      },
    },
    socialProviders: {
      ...(hasGoogleOAuth
        ? {
            google: {
              clientId: googleClientId,
              clientSecret: googleClientSecret,
              requireEmailVerification: true,
            },
          }
        : {}),
      ...(hasGithubOAuth
        ? {
            github: {
              clientId: githubClientId,
              clientSecret: githubClientSecret,
              requireEmailVerification: true,
            },
          }
        : {}),
    },
    plugins: [
      organization({
        allowUserToCreateOrganization: true,
        requireEmailVerificationOnInvitation: true,
        organizationHooks: {
          beforeCreateInvitation: ({ invitation }) => {
            if (!INVITATION_ROLES.has(invitation.role)) {
              throw new APIError("BAD_REQUEST", {
                message: "An invitation has one role: owner, admin or member",
              });
            }
            return Promise.resolve();
          },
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
            await removeOrganizationMember(pool, left.id, member.userId);
          },
          // A sync between the two may have read the list with the member.
          afterRemoveMember: async ({ organization: left }) => {
            await reportMemberSync(pool, left.id);
          },
          beforeDeleteOrganization: async ({ organization: deleted }) => {
            formerMembers.set(
              deleted.id,
              await removeAllOrganizationMembers(pool, deleted.id)
            );
          },
          afterDeleteOrganization: async ({ organization: deleted }) => {
            const former = formerMembers.get(deleted.id);
            formerMembers.delete(deleted.id);
            await reportMemberSync(pool, deleted.id, former);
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
        // The session token of the API is signed on the server for each call.
        disableSettingJwtHeader: true,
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
      oauthApps({
        // A person who is not signed in goes to the consent page, which sends
        // them through the sign-in with the signed query and back.
        loginPage: OAUTH_CONSENT_PAGE,
        consentPage: OAUTH_CONSENT_PAGE,
        // An access token is opaque, and the API takes none of them: it is only
        // for the userinfo of this dashboard. The provider would sign a JWT for
        // an audience in its `resources` option, which is not set on purpose.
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
              emailVerified: boolean;
            }>(
              `SELECT "defaultOrganizationId", "emailVerified" FROM "user" WHERE id = $1`,
              [session.userId]
            );
            // Every way to sign in ends here.
            if (result.rows[0]?.emailVerified === false) {
              return false;
            }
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
    hooks: {
      before: createAuthMiddleware(async (ctx) => {
        if (EMAIL_LINKS.has(ctx.path)) {
          await readSignUp(ctx);
        }
        if (ctx.path === MAGIC_LINK) {
          await proveMagicLinkEmail(ctx, ctx.query?.token);
        }
        // Leaving an organization has no organization hook.
        if (ctx.path === "/organization/leave") {
          const current = await getSessionFromCtx(ctx);
          const organizationId = ctx.body?.organizationId;
          if (current && typeof organizationId === "string") {
            await removeLeavingMember(pool, organizationId, current.user.id);
          }
        }
      }),
      after: createAuthMiddleware(async (ctx) => {
        const { returned } = ctx.context;
        if (EMAIL_LINKS.has(ctx.path) && isAPIError(returned)) {
          const page = await newPasswordPage(
            ctx,
            new Headers(returned.headers).get("location")
          );
          if (page) {
            throw ctx.redirect(page);
          }
        }
        if (isAPIError(returned)) {
          return;
        }
        if (ctx.path === "/oauth2/token") {
          await requireConsent(ctx.context.adapter, returned);
        }
        if (ctx.path === "/sign-up/email") {
          const { user } = returned as { user: { id: string } };
          await rememberSignUp(ctx, user.id);
        }
        const organizationId = ctx.body?.organizationId;
        if (
          ctx.path === "/organization/leave" &&
          typeof organizationId === "string" &&
          ctx.context.session
        ) {
          await reportMemberSync(pool, organizationId);
        }
      }),
    },
    user: {
      // An account is not made from an email that the provider did not verify.
      validateUserInfo: ({ user, source }) => {
        if (
          source.method === "oauth" &&
          source.action !== "sign-in" &&
          user.emailVerified !== true
        ) {
          return {
            error: "email_not_verified",
            errorDescription:
              "Verify your email with the provider and sign in again",
          };
        }
      },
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
          // A person who chose the project before ids had a prefix has the UUID.
          transform: {
            output: (id) => (typeof id === "string" ? publicId("prj", id) : id),
          },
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
