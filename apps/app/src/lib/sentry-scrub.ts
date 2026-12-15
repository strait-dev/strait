import type * as Sentry from "@sentry/tanstackstart-react";
import {
  FILTERED,
  scrubSensitiveHeaders,
  scrubSensitiveText,
  scrubSensitiveUrl,
} from "./telemetry-scrub";

const SENSITIVE_KEY_PATTERN =
  /(password|passwd|secret|token|authorization|cookie|credential|private[_-]?key|api[_-]?key|invitation|otp|backup|recovery|session|email)/i;

const SENSITIVE_EXACT_KEYS = new Set(["code", "state", "sig", "signature"]);

function isSensitiveKey(key: string): boolean {
  const lower = key.toLowerCase();
  return SENSITIVE_EXACT_KEYS.has(lower) || SENSITIVE_KEY_PATTERN.test(lower);
}

function scrubString(value: string): string {
  if (
    value.startsWith("/") ||
    value.startsWith("http://") ||
    value.startsWith("https://")
  ) {
    return scrubSensitiveUrl(value);
  }
  return scrubSensitiveText(value);
}

function scrubValue(value: unknown, seen = new WeakSet<object>()): unknown {
  if (typeof value === "string") {
    return scrubString(value);
  }
  if (!value || typeof value !== "object") {
    return value;
  }
  if (Array.isArray(value)) {
    if (seen.has(value)) {
      return "[Circular]";
    }
    seen.add(value);
    return value.map((entry) => scrubValue(entry, seen));
  }
  if (
    value instanceof Date ||
    value instanceof RegExp ||
    value instanceof Error
  ) {
    return value;
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    return value;
  }
  if (seen.has(value)) {
    return "[Circular]";
  }
  seen.add(value);
  const scrubbed: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    scrubbed[key] = isSensitiveKey(key) ? FILTERED : scrubValue(entry, seen);
  }
  return scrubbed;
}

export function scrubSentryEvent<E extends Sentry.Event>(event: E): E | null {
  if (event.request?.url) {
    event.request.url = scrubSensitiveUrl(event.request.url);
  }
  if (event.request?.headers) {
    event.request.headers = scrubSensitiveHeaders(
      event.request.headers
    ) as Record<string, string>;
  }
  if (event.request && "data" in event.request) {
    event.request.data = scrubValue(event.request.data);
  }
  if (event.request && "query_string" in event.request) {
    const query = scrubValue(event.request.query_string);
    event.request.query_string =
      typeof query === "string" ? query : event.request.query_string;
  }
  if (event.extra) {
    event.extra = scrubValue(event.extra) as Record<string, unknown>;
  }
  if (event.contexts) {
    event.contexts = scrubValue(event.contexts) as typeof event.contexts;
  }
  if (event.tags) {
    event.tags = scrubValue(event.tags) as typeof event.tags;
  }
  if (event.breadcrumbs) {
    event.breadcrumbs = event.breadcrumbs.map(
      (breadcrumb) => scrubSentryBreadcrumb(breadcrumb) ?? breadcrumb
    );
  }
  if (typeof event.message === "string") {
    event.message = scrubString(event.message);
  }
  if (event.exception?.values) {
    for (const exception of event.exception.values) {
      if (typeof exception.value === "string") {
        exception.value = scrubString(exception.value);
      }
    }
  }
  if (event.user) {
    event.user.email = undefined;
    event.user.username = undefined;
    event.user.ip_address = undefined;
  }
  return event;
}

export function scrubSentryBreadcrumb(
  breadcrumb: Sentry.Breadcrumb
): Sentry.Breadcrumb | null {
  if (breadcrumb.message) {
    breadcrumb.message = scrubSensitiveText(breadcrumb.message);
  }
  if (breadcrumb.data) {
    breadcrumb.data = scrubValue(breadcrumb.data) as Record<string, unknown>;
  }
  return breadcrumb;
}

type SentryScrubLog = {
  level: string;
  message: unknown;
  attributes?: Record<string, unknown>;
  severityNumber?: number;
};

export function scrubSentryLog<T extends SentryScrubLog>(log: T): T {
  const message =
    typeof log.message === "string"
      ? scrubString(log.message)
      : scrubValue(log.message);
  const next: SentryScrubLog = { ...log, message };
  if (log.attributes) {
    next.attributes = scrubValue(log.attributes) as Record<string, unknown>;
  }
  return next as T;
}
