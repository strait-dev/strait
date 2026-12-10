import { notFound } from "@tanstack/react-router";
import { apiErrorStatus, REFUSED_PATH_SEGMENT } from "@/lib/api-error-status";

/**
 * The Go API answers an unknown entity, and any path id that is not a UUID, with
 * a 404. A 400 means the request itself was wrong, so it is a real failure and
 * never a not-found page. An id the dashboard will not even put in an API path
 * names no entity either.
 */
export const isMissingEntityError = (error: unknown): boolean =>
  apiErrorStatus(error) === 404 ||
  (error instanceof Error && error.message.startsWith(REFUSED_PATH_SEGMENT));

/**
 * Runs a detail-page loader and turns a missing entity into the router's
 * not-found state, so the route renders its not-found view instead of the
 * generic crash page. Any other failure is re-thrown unchanged.
 */
export const loadOrNotFound = async <T>(load: () => Promise<T>): Promise<T> => {
  try {
    return await load();
  } catch (error) {
    if (isMissingEntityError(error)) {
      throw notFound();
    }
    throw error;
  }
};
