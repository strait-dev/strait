import { createServerFn } from "@tanstack/react-start";
import { getRequestHeaders } from "@tanstack/react-start/server";
import { getAuth } from "./auth.server";
import { reuseSession } from "./session-reuse";

type BetterAuthSession = NonNullable<
  Awaited<ReturnType<Awaited<ReturnType<typeof getAuth>>["api"]["getSession"]>>
>;

type PublicSession = {
  user: BetterAuthSession["user"];
  session: Omit<BetterAuthSession["session"], "token">;
};

function toPublicSession(
  session: BetterAuthSession | null
): PublicSession | null {
  if (!session) {
    return null;
  }
  const { token: _token, ...publicSession } = session.session;
  return {
    user: session.user,
    session: publicSession,
  };
}

const readSession = createServerFn({ method: "GET" }).handler(async () => {
  const headers = getRequestHeaders();
  const session = await (await getAuth()).api.getSession({ headers });
  return toPublicSession(session ?? null);
});

const session = reuseSession(() => readSession());

/**
 * The session of the person, or null when no one is signed in. It decides which
 * page opens and what it shows. Every server function reads the session again
 * by itself, so an answer that is a few seconds old gives no access.
 */
export const getSession = session.read;

/** Makes the next page ask for the session again. */
export const forgetSession = session.forget;
