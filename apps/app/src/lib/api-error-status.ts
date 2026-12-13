/**
 * How a failed API request says what it was. A server function error reaches
 * the browser as `new Error(message)` and nothing else, so the HTTP status has
 * to be in the message. This module writes that form and reads it back; no
 * other module spells it.
 *
 * The status is read only from the start of the message, so text the API echoes
 * in the detail cannot stand for it.
 */
const API_FAILURE = /^API [A-Z]+ \S+ failed \((\d{3})\): /;

export const apiFailureMessage = (
  method: string,
  path: string,
  status: number,
  detail: string
): string => `API ${method} ${path} failed (${status}): ${detail}`;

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

/** Starts the message of a value that cannot be a segment of an API path. */
export const REFUSED_PATH_SEGMENT = "API path segment ";
