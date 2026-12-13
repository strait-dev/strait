import { apiErrorStatus, apiRetryAfterSeconds } from "@/lib/api-error-status";
import { isMissingEntityError } from "@/lib/missing-entity";

const MAX_QUERY_RETRIES = 3;
const MAX_BUSY_RETRIES = 2;
/** A page shows its error sooner than it waits longer than this for the API. */
const MAX_RETRY_AFTER_SECONDS = 5;

/** The wait before a request the API was too busy for is sent again, when a person would wait it. */
function busyRetrySeconds(error: unknown): number | undefined {
  if (apiErrorStatus(error) !== 429) {
    return;
  }
  const seconds = apiRetryAfterSeconds(error);
  return seconds !== undefined && seconds <= MAX_RETRY_AFTER_SECONDS
    ? seconds
    : undefined;
}

/** A request the API refused, or that names nothing, is not sent again. A busy API is asked again. */
export function shouldRetryQuery(
  failureCount: number,
  error: unknown
): boolean {
  if (busyRetrySeconds(error) !== undefined) {
    return failureCount < MAX_BUSY_RETRIES;
  }
  const status = apiErrorStatus(error);
  const refused = status !== undefined && status >= 400 && status < 500;
  if (refused || isMissingEntityError(error)) {
    return false;
  }
  return failureCount < MAX_QUERY_RETRIES;
}

/** Waits as long as a busy API asked, and otherwise twice as long after each failure. */
export function queryRetryDelay(failureCount: number, error: unknown): number {
  const seconds = busyRetrySeconds(error);
  return seconds === undefined
    ? Math.min(1000 * 2 ** failureCount, 30_000)
    : seconds * 1000;
}
