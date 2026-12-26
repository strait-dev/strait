import { getRequest, getRequestHeaders } from "@tanstack/react-start/server";
import { getAuth } from "@/lib/auth.server";

const readSession = async () =>
  await (await getAuth()).api.getSession({ headers: getRequestHeaders() });

type RequestSession = Awaited<ReturnType<typeof readSession>>;

const sessions = new WeakMap<Request, Promise<RequestSession>>();

/**
 * The session of the person who sent the current request, read from the
 * database once for a request that only reads. To draw a page on the server
 * takes many server functions, and each of them asks for it. The next request
 * reads it again, so a sign-out counts at once.
 *
 * A request that may change the session reads it each time.
 */
export function requestSession(): Promise<RequestSession> {
  const request = getRequest();
  if (request.method !== "GET") {
    return readSession();
  }
  let session = sessions.get(request);
  if (!session) {
    session = readSession();
    sessions.set(request, session);
  }
  return session;
}
