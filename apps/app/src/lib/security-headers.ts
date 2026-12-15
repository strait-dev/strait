/**
 * HTTP response hardening and trusted client address handling for the
 * dashboard server.
 *
 * The dashboard sets the session cookie and serves the HTML that runs the
 * OAuth consent flow, so it needs the same browser hardening as the Go API:
 * framing protection, MIME sniffing protection, a restrictive CSP, and HSTS
 * when the public origin is HTTPS.
 */

export const CLIENT_IP_HEADER = "x-strait-client-ip";

const HSTS_VALUE = "max-age=63072000; includeSubDomains";

const STATIC_SECURITY_HEADERS: Record<string, string> = {
  "X-Content-Type-Options": "nosniff",
  "X-Frame-Options": "DENY",
  "X-XSS-Protection": "0",
  "Referrer-Policy": "no-referrer",
  "Permissions-Policy":
    "accelerometer=(), camera=(), geolocation=(), gyroscope=(), magnetometer=(), microphone=(), payment=(), usb=()",
  "X-Permitted-Cross-Domain-Policies": "none",
  "Cross-Origin-Opener-Policy": "same-origin",
  "Cross-Origin-Resource-Policy": "same-origin",
};

const FINGERPRINT_HEADERS = [
  "Server",
  "X-Powered-By",
  "X-AspNet-Version",
  "X-AspNetMvc-Version",
];

const NO_STORE_CONTENT_TYPES = [
  "text/html",
  "application/json",
  "application/problem+json",
  "text/plain",
  "application/xml",
  "text/xml",
];

/**
 * Builds the dashboard CSP. Scripts stay limited to the app bundle, Google
 * Identity Services for One Tap, and inline hydration scripts emitted by
 * TanStack Start. Inline styles are required by React and the Google Fonts
 * stylesheet. In development Vite HMR also needs WebSocket connections.
 */
export function dashboardContentSecurityPolicy(
  development = process.env.NODE_ENV !== "production"
): string {
  const connectSources = [
    "'self'",
    "https:",
    ...(development ? ["ws:", "wss:"] : []),
  ];
  return [
    "default-src 'self'",
    "script-src 'self' 'unsafe-inline' https://accounts.google.com",
    "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
    "img-src 'self' data: blob: https:",
    "font-src 'self' data: https://fonts.gstatic.com",
    `connect-src ${connectSources.join(" ")}`,
    "frame-src https://accounts.google.com",
    "worker-src 'self' blob:",
    "media-src 'self' blob:",
    "manifest-src 'self'",
    "object-src 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "frame-ancestors 'none'",
  ].join("; ");
}

function requestUsesHTTPS(request: Request): boolean {
  if (process.env.BETTER_AUTH_URL?.startsWith("https://")) {
    return true;
  }
  try {
    return new URL(request.url).protocol === "https:";
  } catch {
    return false;
  }
}

function shouldNotStore(contentType: string): boolean {
  const mediaType = contentType.split(";", 1)[0]?.trim().toLowerCase() ?? "";
  return NO_STORE_CONTENT_TYPES.includes(mediaType);
}

/**
 * Removes any client-supplied trusted-address header and replaces it with the
 * socket peer address when the runtime exposes one. Better Auth is configured
 * to read only this header, so a spoofed X-Forwarded-For cannot move a caller
 * into another rate-limit or session bucket.
 */
export function prepareRequestHeaders(request: Request): void {
  request.headers.delete(CLIENT_IP_HEADER);
  request.headers.delete("x-forwarded-for");

  const address = (request as Request & { ip?: unknown }).ip;
  if (typeof address === "string" && address.trim() !== "") {
    request.headers.set(CLIENT_IP_HEADER, address.trim());
  }
}

/**
 * Applies baseline security headers to a response and strips server
 * fingerprinting headers. HTML and JSON responses without an explicit cache
 * policy are marked no-store so token-bearing pages and auth replies are not
 * kept by shared or browser caches.
 */
export function withSecurityHeaders(
  response: Response,
  request: Request
): Response {
  const headers = new Headers(response.headers);
  for (const [name, value] of Object.entries(STATIC_SECURITY_HEADERS)) {
    headers.set(name, value);
  }
  headers.set("Content-Security-Policy", dashboardContentSecurityPolicy());

  if (requestUsesHTTPS(request)) {
    headers.set("Strict-Transport-Security", HSTS_VALUE);
  }

  for (const name of FINGERPRINT_HEADERS) {
    headers.delete(name);
  }

  const contentType = headers.get("content-type") ?? "";
  if (!headers.has("cache-control") && shouldNotStore(contentType)) {
    headers.set("Cache-Control", "no-store");
    headers.set("Pragma", "no-cache");
  }

  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}
