import * as z from "zod";

const REDIRECT_SAFE_ORIGIN = "https://strait.invalid";
const REDIRECT_ENCODED_FORBIDDEN = /%(?:2f|5c)/i;
const REDIRECT_ENCODED_CONTROL = /%(?:0[0-9a-f]|1[0-9a-f]|7f)/i;
const QUERY_OR_FRAGMENT = /[?#]/;

function hasForbiddenRedirectChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code < 0x20 || code === 0x7f || value[i] === "\\") {
      return true;
    }
  }
  return false;
}

/**
 * Returns a same-origin relative path, or undefined when the value could
 * navigate away from the dashboard. The URL parser strips ASCII tab, newline
 * and carriage return characters, so "/\t/evil.example" would otherwise become
 * protocol-relative "//evil.example".
 */
export function safeRedirectPath(
  value: string | undefined
): string | undefined {
  const path = value ?? "";
  if (!path.startsWith("/") || path.startsWith("//")) {
    return;
  }
  // An encoded slash or backslash is refused in the path only: in the query it
  // cannot change where the browser goes, and a signed OAuth query has them.
  const pathEnd = path.search(QUERY_OR_FRAGMENT);
  const pathOnly = pathEnd === -1 ? path : path.slice(0, pathEnd);
  if (
    hasForbiddenRedirectChar(path) ||
    REDIRECT_ENCODED_FORBIDDEN.test(pathOnly) ||
    REDIRECT_ENCODED_CONTROL.test(path)
  ) {
    return;
  }
  try {
    if (new URL(path, REDIRECT_SAFE_ORIGIN).origin !== REDIRECT_SAFE_ORIGIN) {
      return;
    }
  } catch {
    return;
  }
  return path;
}

const safeRedirect = z
  .string()
  .optional()
  .transform((val) => safeRedirectPath(val))
  .catch(undefined);

export const authSearchSchema = z.object({
  redirect: safeRedirect,
  error: z.string().optional().catch(undefined),
  utm_source: z.string().optional().catch(undefined),
  utm_medium: z.string().optional().catch(undefined),
  utm_campaign: z.string().optional().catch(undefined),
  utm_term: z.string().optional().catch(undefined),
  utm_content: z.string().optional().catch(undefined),
  ref: z.string().optional().catch(undefined),
});
