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

/**
 * Loads a detail page's entity and what the page shows beside it, in parallel,
 * and lets the entity's answer decide whether the page is not found. A request
 * about an entity that is not there can fail some other way (a list filtered by
 * a malformed id is a 400), and which one failed first must not choose the page.
 * When the entity loaded, a related request that failed, a 404 included, is an
 * error.
 *
 * It answers only once every request has. A server render that gives up while a
 * query is still pending sends the browser its promise, which rejects there with
 * nothing to catch it.
 */
export const loadEntityOrNotFound = async (
  entity: () => Promise<unknown>,
  ...related: (() => Promise<unknown>)[]
): Promise<void> => {
  const [first, ...rest] = await Promise.allSettled(
    [entity, ...related].map((load) => load())
  );
  if (first?.status === "rejected") {
    await loadOrNotFound(() => Promise.reject(first.reason));
  }
  const failed = rest.find((result) => result.status === "rejected");
  if (failed) {
    throw failed.reason;
  }
};
