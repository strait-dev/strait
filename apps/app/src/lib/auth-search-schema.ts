import * as z from "zod";

const REDIRECT_SAFE_ORIGIN = "https://strait.invalid";
const REDIRECT_ENCODED_FORBIDDEN = /%(?:0[0-9a-f]|1[0-9a-f]|7f|2f|5c)/i;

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
export function safeRedirectPath(value: string | undefined): string | undefined {
  const path = value ?? "";
  if (!path.startsWith("/") || path.startsWith("//")) {
    return;
  }
  if (
    hasForbiddenRedirectChar(path) ||
    REDIRECT_ENCODED_FORBIDDEN.test(path)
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
