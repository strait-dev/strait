import { notFound } from "@tanstack/react-router";

/**
 * The Go API answers an unknown entity, and any path id that is not a UUID, with
 * a 404. A 400 means the request itself was wrong, so it is a real failure and
 * never a not-found page. The server function error carries the API's HTTP
 * status as a typed `status` field; the message is for people and is not read.
 */
const statusOf = (error: unknown): number | undefined => {
  if (typeof error !== "object" || error === null || !("status" in error)) {
    return;
  }
  return typeof error.status === "number" ? error.status : undefined;
};

export const isMissingEntityError = (error: unknown): boolean =>
  statusOf(error) === 404;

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
