import { apiErrorStatus } from "@/lib/api-error-status";
import { isMissingEntityError } from "@/lib/missing-entity";

const MAX_QUERY_RETRIES = 3;

/** A request the API refused, or that names nothing, is not sent again. */
export function shouldRetryQuery(
  failureCount: number,
  error: unknown
): boolean {
  const status = apiErrorStatus(error);
  const refused = status !== undefined && status >= 400 && status < 500;
  if (refused || isMissingEntityError(error)) {
    return false;
  }
  return failureCount < MAX_QUERY_RETRIES;
}
