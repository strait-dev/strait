/** Claims of a person that an app can ask for without the scope they belong to. */
const CLAIM_SCOPES: Record<string, string> = {
  name: "profile",
  given_name: "profile",
  family_name: "profile",
  picture: "profile",
  email: "email",
  email_verified: "email",
};

const LOOPBACK_IPV4 = /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/;

function parseUrl(uri: string): URL | null {
  try {
    return new URL(uri);
  } catch {
    return null;
  }
}

/** The address without its port, when it is plain http on the person's own computer. */
function withoutLoopbackPort(uri: string): string | null {
  const url = parseUrl(uri);
  if (
    url?.protocol !== "http:" ||
    !(
      url.hostname === "localhost" ||
      url.hostname === "[::1]" ||
      LOOPBACK_IPV4.test(url.hostname)
    )
  ) {
    return null;
  }
  url.port = "";
  return url.href;
}

/**
 * Whether the client registered this redirect address. It must be the same
 * text. Only an app that is not a web app may change the port, and only on the
 * person's own computer (RFC 8252, section 7.3). The OAuth provider applies the
 * same rule again before it sends a code.
 */
export function isRegisteredRedirect(
  client: { applicationType?: string | null; redirectUris?: string[] | null },
  requested: string
): boolean {
  const url = parseUrl(requested);
  if (!url || url.username || url.password || requested.includes("#")) {
    return false;
  }
  const registered = client.redirectUris ?? [];
  if (registered.includes(requested)) {
    return true;
  }
  const loopback =
    client.applicationType === "web" ? null : withoutLoopbackPort(requested);
  return (
    loopback !== null &&
    registered.some((uri) => withoutLoopbackPort(uri) === loopback)
  );
}

/** Where a redirect address leads: its host, with the scheme when an app on the device opens it. */
export function redirectHost(uri: string): string {
  const url = parseUrl(uri);
  if (!url) {
    return "";
  }
  if (url.protocol === "https:" || url.protocol === "http:") {
    return url.host;
  }
  return url.host ? `${url.protocol}//${url.host}` : url.protocol;
}

/** The scopes that a request gives, with those of the single claims it asks for. */
export function scopesToShow(
  scopes: string[],
  claims: string | null
): string[] {
  const shown = new Set(scopes);
  if (claims) {
    const asked: unknown = JSON.parse(claims)?.userinfo;
    for (const claim of Object.keys(asked ?? {})) {
      shown.add(CLAIM_SCOPES[claim] ?? claim);
    }
  }
  return [...shown];
}
