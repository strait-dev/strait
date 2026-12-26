/**
 * How a failed API request says what it was. A server function error reaches
 * the browser as `new Error(message)` and nothing else, so the HTTP status has
 * to be in the message. This module writes that form and reads it back; no
 * other module spells it.
 *
 * The status is read only from the start of the message, so text the API echoes
 * in the detail cannot stand for it.
 */
const API_FAILURE =
  /^API [A-Z]+ \S+ failed \((\d{3})(?:, retry after (\d{1,5}) s)?\): /;
const WHOLE_SECONDS = /^\d{1,5}$/;

/** `retryAfter` is the `Retry-After` header of the answer, kept when it is a number of seconds. */
export const apiFailureMessage = (
  method: string,
  path: string,
  status: number,
  detail: string,
  retryAfter?: string | null
): string => {
  const wait =
    retryAfter && WHOLE_SECONDS.test(retryAfter)
      ? `, retry after ${retryAfter} s`
      : "";
  return `API ${method} ${path} failed (${status}${wait}): ${detail}`;
};

/** The seconds the API asked to wait before the request is sent again, when it named them. */
export const apiRetryAfterSeconds = (error: unknown): number | undefined => {
  const seconds =
    error instanceof Error && API_FAILURE.exec(error.message)?.[2];
  return seconds ? Number(seconds) : undefined;
};

/** The HTTP status of a failed API request, on the server or in the browser. */
export const apiErrorStatus = (error: unknown): number | undefined => {
  if (typeof error !== "object" || error === null) {
    return;
  }
  if ("status" in error && typeof error.status === "number") {
    return error.status;
  }
  if (!(error instanceof Error)) {
    return;
  }
  const match = API_FAILURE.exec(error.message);
  return match?.[1] ? Number(match[1]) : undefined;
};

const failureDetail = (error: unknown, field: "code" | "message") => {
  if (!(error instanceof Error && API_FAILURE.test(error.message))) {
    return;
  }
  try {
    const detail: unknown = JSON.parse(error.message.replace(API_FAILURE, ""));
    if (typeof detail === "object" && detail !== null && field in detail) {
      const value = (detail as Record<string, unknown>)[field];
      return typeof value === "string" ? value : undefined;
    }
  } catch {
    return;
  }
};

/** The `code` of a failed API request, such as `analytics_timeout`, on the server or in the browser. */
export const apiErrorCode = (error: unknown): string | undefined =>
  failureDetail(error, "code");

/**
 * What the API says is wrong with the request, for a 400, a 409 or a 422. The
 * text of any other failure is not about what the person typed.
 */
export const apiErrorText = (error: unknown): string | undefined =>
  [400, 409, 422].includes(apiErrorStatus(error) ?? 0)
    ? failureDetail(error, "message")
    : undefined;

/** What to tell the person next to "it failed": what is wrong, or when to try again. */
export const apiFailureHint = (error: unknown): string | undefined => {
  const seconds = apiRetryAfterSeconds(error);
  return (
    apiErrorText(error) ??
    (seconds ? `Try again in ${seconds} seconds.` : undefined)
  );
};

/** Starts the message of a value that cannot be a segment of an API path. */
export const REFUSED_PATH_SEGMENT = "API path segment ";
