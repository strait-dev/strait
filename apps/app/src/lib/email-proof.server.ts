/**
 * What happens when a person opens a link that proves their email for the
 * first time: the link of the sign-up, or a magic link.
 *
 * Everything that the account collected before the proof ends in the
 * transaction that marks the email as verified. The password stays only when
 * the link is opened in the browser that signed up. Any other browser is led
 * to the page that sets a new one.
 */
import type { AuthContext as BetterAuthContext } from "better-auth";
import { safeRedirectPath } from "@/lib/auth-search-schema";
import { revokeSessions } from "@/lib/strait-access.server";

const SIGN_UP_COOKIE = "strait.sign_up";
const DAY_SECONDS = 24 * 60 * 60;
const RESET_TOKEN_MS = 60 * 60 * 1000;
/** More sessions than an account without a verified email can have. */
const SESSION_LIMIT = 10_000;

type Transaction = Pick<
  BetterAuthContext["adapter"],
  "deleteMany" | "findMany" | "updateMany"
>;

type AuthContext = Pick<
  BetterAuthContext,
  "baseURL" | "internalAdapter" | "secret"
> & {
  adapter: {
    transaction: <T>(work: (trx: Transaction) => Promise<T>) => Promise<T>;
  };
};

/** The parts of a Better Auth hook context that this module uses. */
type HookContext = {
  request?: Request;
  context: AuthContext;
  getSignedCookie: (
    name: string,
    secret: string
  ) => Promise<string | false | null>;
  setSignedCookie: (
    name: string,
    value: string,
    secret: string,
    options: {
      httpOnly: boolean;
      maxAge: number;
      path: string;
      sameSite: "lax";
      secure: boolean;
    }
  ) => Promise<string>;
  redirect: (url: string) => Error;
};

/** The account that the browser of a request signed up as. */
const signedUpAs = new WeakMap<Request, string>();
/** The account whose password ended during a request. */
const endedPasswordOf = new WeakMap<Request, string>();

const isSecure = (context: AuthContext): boolean =>
  context.baseURL.startsWith("https://");

/** With the prefix, a browser takes the cookie from this host only. */
const cookieName = (context: AuthContext): string =>
  isSecure(context) ? `__Host-${SIGN_UP_COOKIE}` : SIGN_UP_COOKIE;

/**
 * Remembers in the browser which account it signed up as. The answer for an
 * email that already has an account names an id that does not exist, so the
 * cookie of that browser proves nothing.
 */
export const rememberSignUp = async (
  ctx: HookContext,
  userId: string
): Promise<void> => {
  await ctx.setSignedCookie(
    cookieName(ctx.context),
    userId,
    ctx.context.secret,
    {
      httpOnly: true,
      maxAge: DAY_SECONDS,
      path: "/",
      sameSite: "lax",
      secure: isSecure(ctx.context),
    }
  );
};

/** Reads the cookie of the sign-up before a link is handled. */
export const readSignUp = async (ctx: HookContext): Promise<void> => {
  const userId = await ctx.getSignedCookie(
    cookieName(ctx.context),
    ctx.context.secret
  );
  if (ctx.request && userId) {
    signedUpAs.set(ctx.request, userId);
  }
};

/**
 * Marks an email as verified and ends what the account collected before: its
 * sign-ins with a provider, its passkeys, its two-factor settings, its
 * sessions, and its password unless this browser chose it. A second call changes nothing.
 */
export const proveEmail = async (
  context: AuthContext,
  userId: string,
  request?: Request
): Promise<void> => {
  const keepsPassword =
    request !== undefined && signedUpAs.get(request) === userId;
  const ofUser = { field: "userId", value: userId };

  const endedPassword = await context.adapter.transaction(async (trx) => {
    // This comes first: it holds the row, so only one link does the rest.
    const proved = await trx.updateMany({
      model: "user",
      where: [
        { field: "id", value: userId },
        { field: "emailVerified", value: false },
      ],
      update: {
        emailVerified: true,
        twoFactorEnabled: false,
        updatedAt: new Date(),
      },
    });
    if (!proved) {
      return false;
    }
    await trx.deleteMany({
      model: "account",
      where: [
        ofUser,
        { field: "providerId", operator: "ne", value: "credential" },
      ],
    });
    await trx.deleteMany({ model: "passkey", where: [ofUser] });
    await trx.deleteMany({ model: "twoFactor", where: [ofUser] });
    const passwords = keepsPassword
      ? 0
      : await trx.deleteMany({ model: "account", where: [ofUser] });
    const sessions = await trx.findMany<{ id: string }>({
      model: "session",
      where: [ofUser],
      limit: SESSION_LIMIT,
    });
    await trx.deleteMany({ model: "session", where: [ofUser] });
    if (sessions.length > 0) {
      await revokeSessions(sessions.map(({ id }) => id));
    }
    return passwords > 0;
  });

  if (endedPassword && request) {
    endedPasswordOf.set(request, userId);
  }
};

/** The email that a magic link was sent to, while the link still works. */
const emailOfMagicLink = async (
  context: AuthContext,
  token: string
): Promise<string | undefined> => {
  const sent = await context.internalAdapter.findVerificationValue(
    `magic-link:${token}`
  );
  if (!sent || new Date(sent.expiresAt) <= new Date()) {
    return;
  }
  const { type, email } = JSON.parse(sent.value);
  return type === "magic-link" && typeof email === "string" ? email : undefined;
};

/**
 * Proves the email of a magic link before Better Auth signs the person in, so
 * that both kinds of link follow the same rule.
 */
export const proveMagicLinkEmail = async (
  ctx: HookContext,
  token: unknown
): Promise<void> => {
  if (typeof token !== "string") {
    return;
  }
  const email = await emailOfMagicLink(ctx.context, token);
  if (!email) {
    return;
  }
  const found = await ctx.context.internalAdapter.findUserByEmail(email);
  if (found && !found.user.emailVerified) {
    await proveEmail(ctx.context, found.user.id, ctx.request);
  }
};

/**
 * Where a link whose proof ended a password leads: to the page that sets a new
 * one, with a token as the mail for a forgotten password has it.
 */
export const newPasswordPage = async (
  ctx: HookContext,
  destination: string | null
): Promise<string | undefined> => {
  const userId = ctx.request && endedPasswordOf.get(ctx.request);
  if (!(userId && destination)) {
    return;
  }
  const token = crypto.randomUUID();
  await ctx.context.internalAdapter.createVerificationValue({
    identifier: `reset-password:${token}`,
    value: userId,
    expiresAt: new Date(Date.now() + RESET_TOKEN_MS),
  });
  const { origin } = new URL(ctx.context.baseURL);
  const after = new URL(destination, origin);
  const page = new URL("/reset-password", origin);
  page.searchParams.set("token", token);
  page.searchParams.set("reason", "verified");
  const redirect =
    after.origin === origin && safeRedirectPath(after.pathname + after.search);
  if (redirect) {
    page.searchParams.set("redirect", redirect);
  }
  return page.toString();
};
