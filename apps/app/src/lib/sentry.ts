import * as Sentry from "@sentry/tanstackstart-react";
import type { AnyRouter } from "@tanstack/react-router";
import { createIsomorphicFn } from "@tanstack/react-start";
import type { AuthUser } from "@/routes/__root";

const ANDROID_WEBOS_IPHONE_IPAD_IPOD_BLACKBERRY_IEMOBILE_OPERA_MINI_REGEX =
  /Android|webOS|iPhone|iPad|iPod|BlackBerry|IEMobile|Opera Mini/i;

const MAX_USER_AGENT_LENGTH = 200;

type SentryCalls = Pick<
  typeof Sentry,
  "captureException" | "setTag" | "setUser"
>;

/** What happened before the SDK of the browser is there is told to it later, in order. */
const MAX_WAITING = 50;
const waiting: ((sdk: SentryCalls) => void)[] = [];

// The compiler of TanStack Start takes the import of the SDK out of the browser
// with the server half, so that no page carries it.
const sdkOfServer = createIsomorphicFn()
  .server((): SentryCalls | undefined => Sentry)
  .client((): SentryCalls | undefined => undefined);

let sdk = sdkOfServer();
let startSdk: (() => void) | undefined;

function tellSentry(call: (sdk: SentryCalls) => void): void {
  if (sdk) {
    call(sdk);
  } else if (startSdk && waiting.length < MAX_WAITING) {
    waiting.push(call);
  }
}

/**
 * Reports an error. All files import it from `@/lib/sentry` and not from the
 * SDK, which the browser loads after the page.
 */
export function captureException(
  ...args: Parameters<typeof Sentry.captureException>
): void {
  tellSentry((sentry) => sentry.captureException(...args));
  startSdk?.();
}

/** Runs once the page has loaded and the browser has nothing better to do. */
function afterPageLoad(run: () => void): void {
  const whenIdle = () => {
    // Safari has no requestIdleCallback.
    if ("requestIdleCallback" in window) {
      window.requestIdleCallback(run, { timeout: 3000 });
    } else {
      setTimeout(run, 1000);
    }
  };
  if (document.readyState === "complete") {
    whenIdle();
  } else {
    window.addEventListener("load", whenIdle, { once: true });
  }
}

/**
 * Prepares Sentry for the browser. The SDK is larger than a page, so it comes
 * after the page, or at once when there is an error to report. Until then the
 * errors that nothing catches are kept for it.
 */
export function initializeSentry(router: AnyRouter): void {
  const dsn = import.meta.env.VITE_SENTRY_DSN;
  if (import.meta.env.DEV || router.isServer || !dsn || startSdk || sdk) {
    return;
  }

  const keep = (error: unknown, type: string) => {
    tellSentry((sentry) =>
      sentry.captureException(error, { mechanism: { handled: false, type } })
    );
    startSdk?.();
  };
  const onError = (event: ErrorEvent) =>
    keep(event.error ?? event.message, "auto.browser.global_handlers.onerror");
  const onRejection = (event: PromiseRejectionEvent) =>
    keep(event.reason, "auto.browser.global_handlers.onunhandledrejection");
  window.addEventListener("error", onError);
  window.addEventListener("unhandledrejection", onRejection);

  let loading = false;
  startSdk = () => {
    if (loading || sdk) {
      return;
    }
    loading = true;
    import("./sentry-browser")
      .then(({ startBrowserSentry }) => {
        // From here the SDK listens by itself.
        window.removeEventListener("error", onError);
        window.removeEventListener("unhandledrejection", onRejection);
        sdk = startBrowserSentry(router, dsn);
        for (const call of waiting.splice(0)) {
          call(sdk);
        }
      })
      .catch(() => {
        // Offline, or a blocker. The next error tries again.
        loading = false;
      });
  };
  afterPageLoad(startSdk);
}

const setUser = (user: Parameters<typeof Sentry.setUser>[0]) =>
  tellSentry((sentry) => sentry.setUser(user));
const setTag = (...args: Parameters<typeof Sentry.setTag>) =>
  tellSentry((sentry) => sentry.setTag(...args));

/**
 * Sets essential user context in Sentry for error tracking
 * Only includes information necessary for debugging errors
 */
export function setSentryUser(session: { user: AuthUser } | null) {
  if (!session?.user) {
    // Clear user context when no session or user
    setUser(null);
    return;
  }

  const user = session.user;

  // Set essential user context for error debugging
  setUser({
    id: user.id,
    // Organization context is critical for multi-tenant error debugging
    ...(user.defaultOrganizationId && {
      organization_id: user.defaultOrganizationId,
    }),
  });

  // Only set tags that are useful for error filtering and prioritization
  if (user.defaultOrganizationId) {
    setTag("organization_id", user.defaultOrganizationId);
  }
}

/**
 * Clears user context in Sentry when user logs out
 */
export function clearSentryUser() {
  setUser(null);
  // Clear organization tag
  setTag("organization_id", null);
}

/**
 * Captures authentication errors with essential context for debugging
 */
export function captureSentryAuthError(
  error: unknown,
  context: {
    operation:
      | "signin"
      | "signup"
      | "email-signin"
      | "magic-link"
      | "passkey"
      | "sso"
      | "2fa-verify"
      | "password-reset"
      | "password-reset-request"
      | "accept-invitation"
      | "google-oauth";
    email?: string;
    provider?: "google" | "github" | "passkey" | "magic-link" | "sso" | "email";
    invitationId?: string;
  }
) {
  // Set tags for filtering in Sentry dashboard
  setTag("auth.operation", context.operation);
  setTag("auth.provider", context.provider || "google");

  if (context.invitationId) {
    setTag("auth.has_invitation", true);
  }

  // Get user agent for additional debugging context
  const userAgent =
    typeof navigator === "undefined" ? undefined : navigator.userAgent;
  const isMobile = userAgent
    ? ANDROID_WEBOS_IPHONE_IPAD_IPOD_BLACKBERRY_IEMOBILE_OPERA_MINI_REGEX.test(
        userAgent
      )
    : false;

  // Capture the error with context
  captureException(error, {
    extra: {
      operation: context.operation,
      provider: context.provider || "email",
      email_domain: context.email ? context.email.split("@")[1] : undefined,
      has_invitation: !!context.invitationId,
      is_mobile: isMobile,
      browser_info: userAgent
        ? {
            is_mobile: isMobile,
            user_agent: userAgent.slice(0, MAX_USER_AGENT_LENGTH), // Truncate for privacy
          }
        : undefined,
    },
  });
}
