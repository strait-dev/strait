import * as Sentry from "@sentry/tanstackstart-react";
import {
  scrubSentryBreadcrumb,
  scrubSentryEvent,
  scrubSentryLog,
  scrubSentrySpan,
} from "./src/lib/sentry-scrub";

const dsn = process.env.VITE_SENTRY_DSN;

if (dsn) {
  Sentry.init({
    dsn,
    environment: process.env.VITE_SENTRY_ENVIRONMENT || "production",
    sendDefaultPii: false,
    beforeSend: scrubSentryEvent,
    beforeSendTransaction: scrubSentryEvent,
    beforeSendSpan: scrubSentrySpan,
    beforeBreadcrumb: scrubSentryBreadcrumb,
    beforeSendLog: scrubSentryLog,
    enableLogs: true,
    tracesSampleRate: 1.0,
    profilesSampleRate: 1.0,
  });
}
