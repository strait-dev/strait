import { Cause, Effect, Exit } from "effect";

/**
 * Runs an effect and, on failure, rejects with the error the effect carried.
 * `Effect.runPromise` wraps it in a `FiberFailure` that keeps the message and
 * drops the own properties, so the HTTP `status` of an API failure would be
 * lost before a loader could read it.
 */
export const runPromiseUnwrapped = async <A, E>(
  effect: Effect.Effect<A, E>
): Promise<A> => {
  const exit = await Effect.runPromiseExit(effect);
  if (Exit.isSuccess(exit)) {
    return exit.value;
  }
  throw Cause.squash(exit.cause);
};
