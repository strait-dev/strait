/**
 * Shared URL, header, and event-property scrubbing for client telemetry.
 *
 * Authentication tokens, OAuth codes, invitation ids, and password-reset
 * tokens travel in URLs. Sentry and PostHog strip them before events leave the
 * browser, so a captured pageview or error never leaks a bearer credential.
 */

export const FILTERED = "[Filtered]";

const SENSITIVE_QUERY_KEYS = new Set([
  "access_token",
  "auth_token",
  "code",
  "id_token",
  "invitation",
  "invitation_id",
  "refresh_token",
  "state",
  "token",
]);

const SENSITIVE_HEADERS = new Set([
  "authorization",
  "cookie",
  "proxy-authorization",
  "set-cookie",
  "x-api-key",
  "x-internal-secret",
]);

const TOKEN_QUERY_RE =
  /(^|[?&])((?:access_token|auth_token|code|id_token|invitation|invitation_id|refresh_token|state|token)=)[^&#\s]+/gi;

const SENSITIVE_PATH_PATTERNS: [RegExp, string][] = [
  [/^\/invitation\/[^/]+/, "/invitation/[Filtered]"],
  [/^\/reset-password\/[^/]+/, "/reset-password/[Filtered]"],
  [/^\/verify-email\/[^/]+/, "/verify-email/[Filtered]"],
];

export function scrubSensitiveUrl(value: string): string {
  try {
    const url = new URL(value, "https://redacted.invalid");
    for (const key of Array.from(url.searchParams.keys())) {
      if (SENSITIVE_QUERY_KEYS.has(key.toLowerCase())) {
        url.searchParams.set(key, FILTERED);
      }
    }
    for (const [pattern, replacement] of SENSITIVE_PATH_PATTERNS) {
      if (pattern.test(url.pathname)) {
        url.pathname = replacement;
      }
    }
    if (value.startsWith("http://") || value.startsWith("https://")) {
      return url.toString();
    }
    return `${url.pathname}${url.search}${url.hash}`;
  } catch {
    return scrubSensitiveText(value);
  }
}

export function scrubSensitiveText(value: string): string {
  return value.replace(TOKEN_QUERY_RE, `$1$2${FILTERED}`);
}

export function scrubSensitiveHeaders(headers: unknown): unknown {
  if (!(headers && typeof headers === "object")) {
    return headers;
  }

  const scrubbed: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(headers)) {
    scrubbed[key] = SENSITIVE_HEADERS.has(key.toLowerCase()) ? FILTERED : value;
  }
  return scrubbed;
}

function isUrlProperty(key: string): boolean {
  const lower = key.toLowerCase();
  return (
    lower === "url" ||
    lower === "href" ||
    lower === "pathname" ||
    lower === "$pathname" ||
    lower.includes("url") ||
    lower.includes("referrer") ||
    lower.includes("href") ||
    lower.includes("pathname")
  );
}

function scrubPropertyValue(key: string, value: unknown): unknown {
  if (typeof value === "string") {
    return isUrlProperty(key)
      ? scrubSensitiveUrl(value)
      : scrubSensitiveText(value);
  }
  if (Array.isArray(value)) {
    return value.map((entry) => scrubPropertyValue("", entry));
  }
  if (value && typeof value === "object") {
    const scrubbed: Record<string, unknown> = {};
    for (const [entryKey, entryValue] of Object.entries(value)) {
      // PostHog's ingest requires the project API key in the `token` property.
      scrubbed[entryKey] =
        entryKey === "token"
          ? entryValue
          : scrubPropertyValue(entryKey, entryValue);
    }
    return scrubbed;
  }
  return value;
}

export function scrubPostHogEvent<
  T extends { properties?: Record<string, unknown> | null } | null,
>(event: T): T {
  if (!event?.properties) {
    return event;
  }
  const properties: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(event.properties)) {
    properties[key] = key === "token" ? value : scrubPropertyValue(key, value);
  }
  return { ...event, properties };
}
