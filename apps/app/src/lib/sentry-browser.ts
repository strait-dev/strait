import * as Sentry from "@sentry/tanstackstart-react";
import type { AnyRouter } from "@tanstack/react-router";
import { REPLAY_OPTIONS, recordSafePages } from "./sentry-replay";
import {
  scrubSentryBreadcrumb,
  scrubSentryEvent,
  scrubSentryLog,
  scrubSentryPageAddress,
  scrubSentrySpan,
} from "./sentry-scrub";

type Integration = ReturnType<
  typeof Sentry.tanstackRouterBrowserTracingIntegration
>;

/** The types of the package show only what the browser and the server share. */
type BrowserSentry = typeof Sentry & {
  replayIntegration: (
    options: typeof REPLAY_OPTIONS
  ) => Integration & { stop: () => Promise<void> };
  browserProfilingIntegration: () => Integration;
  feedbackIntegration: (options: { colorScheme: "system" }) => Integration;
};

/**
 * Starts the Sentry SDK in the browser. Only `./sentry` loads this file, after
 * the page. Each integration is named on the namespace itself, so that the
 * bundler can leave out the rest of the SDK.
 */
export function startBrowserSentry(router: AnyRouter, dsn: string) {
  const client = Sentry.init({
    dsn,
    // Use explicit env var if set, otherwise infer from Vite's PROD flag
    environment:
      import.meta.env.VITE_SENTRY_ENVIRONMENT ||
      (import.meta.env.PROD ? "production" : "development"),
    sendDefaultPii: false,
    beforeSend: scrubSentryEvent,
    beforeSendTransaction: scrubSentryEvent,
    beforeSendSpan: scrubSentrySpan,
    beforeBreadcrumb: scrubSentryBreadcrumb,
    beforeSendLog: scrubSentryLog,
    integrations: [
      Sentry.tanstackRouterBrowserTracingIntegration(router),
      (Sentry as BrowserSentry).browserProfilingIntegration(),
      Sentry.consoleLoggingIntegration({ levels: ["log", "warn", "error"] }),
      (Sentry as BrowserSentry).feedbackIntegration({ colorScheme: "system" }),
    ],
    enableLogs: true,
    // Every page view and navigation is traced. Lower it when the volume grows.
    tracesSampleRate: 1.0,
    // Of all visits 10% are recorded, and every visit with an error.
    replaysSessionSampleRate: 0.1,
    replaysOnErrorSampleRate: 1.0,
    // A share of the traces above, so 1.0 profiles each of them.
    profilesSampleRate: 1.0,
  });
  if (client) {
    client.addEventProcessor(scrubSentryPageAddress);
    const replay = (Sentry as BrowserSentry).replayIntegration(REPLAY_OPTIONS);
    recordSafePages(router, {
      add: () => client.addIntegration(replay),
      stop: () => {
        replay.stop();
      },
    });
  }
  return Sentry;
}
