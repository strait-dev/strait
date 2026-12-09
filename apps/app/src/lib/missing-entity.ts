import { notFound } from "@tanstack/react-router";

/**
 * The Go API answers an unknown or malformed entity id with a 400 or 404.
 * The server function error keeps the API client message, which names the
 * status, so a detail loader can tell a bad URL from a real failure.
 */
const MISSING_ENTITY_STATUS = /failed \((?:400|404)\)/;

export const isMissingEntityError = (error: unknown): boolean =>
  error instanceof Error && MISSING_ENTITY_STATUS.test(error.message);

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
