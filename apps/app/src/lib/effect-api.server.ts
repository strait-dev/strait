import { Data, Effect } from "effect";
import type {
  ApiAnswer,
  ApiCallArguments,
  ApiDownloadOptions,
  ApiMethod,
  ApiPath,
} from "@/lib/api/operations";
import {
  type ApiClientError,
  apiClientErrorToError,
  apiRequestEffect,
  apiResponseEffect,
} from "@/lib/api-client.server";
import { apiErrorStatus } from "@/lib/api-error-status";
import { runPromiseUnwrapped } from "@/lib/run-unwrapped";
import { captureException } from "@/lib/sentry";

/**
 * Tagged error type for Go API failures within the Effect pipeline.
 *
 * Wraps the original thrown error (`cause`) together with the request
 * `path` and `method` so that downstream error handlers (Sentry reporters,
 * fallback runners) have structured context without parsing error messages.
 */
export class ApiError extends Data.TaggedError("ApiError")<{
  readonly path: string;
  readonly method: string;
  readonly cause: unknown;
}> {}

function reportableCause(cause: unknown): unknown {
  if (
    cause &&
    typeof cause === "object" &&
    "_tag" in cause &&
    cause._tag === "ApiClientError"
  ) {
    return apiClientErrorToError(
      cause as Parameters<typeof apiClientErrorToError>[0]
    );
  }
  return cause;
}

const inCall =
  (method: string, path: string) =>
  <T>(effect: Effect.Effect<T, ApiClientError>): Effect.Effect<T, ApiError> =>
    effect.pipe(
      Effect.mapError((cause) => new ApiError({ path, method, cause }))
    );

type AnyRequest = (
  method: ApiMethod,
  path: string,
  options: unknown
) => Effect.Effect<unknown, ApiClientError>;

/** The call with a body of any type, which spares the compiler the union of them all. */
const callEffect = (
  method: ApiMethod,
  path: string,
  options: unknown
): Effect.Effect<unknown, ApiError> =>
  (apiRequestEffect as unknown as AnyRequest)(method, path, options).pipe(
    inCall(method, path)
  );

/**
 * A call to the Strait API as the signed-in person, with the place of the call
 * in its error. The method and the path pick the types of the options and of
 * the answer, so a call names no types of its own.
 *
 * Pair it with `runWithFallback` (silent fallback) or `runWithSentryReport`
 * (re-throw for React Query error boundaries).
 */
export function apiEffect<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
>(
  method: Method,
  path: Path,
  ...[options]: ApiCallArguments<Method, Path>
): Effect.Effect<ApiAnswer<Method, Path>, ApiError> {
  return callEffect(method, path, options) as Effect.Effect<never, ApiError>;
}

/** Like `apiEffect` for a download: the answer comes with its body unread. */
export function apiDownloadEffect<Path extends ApiPath<"GET">>(
  path: Path,
  options: ApiDownloadOptions<Path>
): Effect.Effect<Response, ApiError> {
  return apiResponseEffect(path, options as never).pipe(inCall("GET", path));
}

/**
 * Runs an Effect pipeline, reports any error to Sentry, and returns
 * the provided `fallback` value on failure.
 *
 * Best for fire-and-forget or best-effort calls (e.g. syncing a
 * project to the Go service) where the caller already has a primary
 * result and the API call is supplementary.
 *
 * @param effect   - The Effect to execute.
 * @param fallback - Value returned when the effect fails.
 */
export function runWithFallback<T>(
  effect: Effect.Effect<T, ApiError>,
  fallback: T
): Promise<T> {
  return Effect.runPromise(
    effect.pipe(
      Effect.tapError((error) =>
        Effect.sync(() =>
          captureException(reportableCause(error.cause), {
            tags: {
              location: "server_function",
              api_path: error.path,
              api_method: error.method,
            },
          })
        )
      ),
      Effect.catchAll(() => Effect.succeed(fallback))
    )
  );
}

/**
 * Runs an Effect pipeline, reports any error to Sentry, then re-throws
 * the original error so React Query receives it naturally.
 *
 * Use this for API hooks where query/mutation error states should be
 * surfaced to the UI via React Query error boundaries.
 *
 * @param effect - The Effect to execute.
 * @param isExpected - Errors that are an answer and not a fault: re-thrown without a report.
 */
export function runWithSentryReport<T>(
  effect: Effect.Effect<T, ApiError>,
  isExpected: (error: unknown) => boolean = () => false
): Promise<T> {
  return runPromiseUnwrapped(
    effect.pipe(
      Effect.tapError((error) =>
        Effect.sync(() => {
          const cause = reportableCause(error.cause);
          // A 403 is how the API answers what the person may not do.
          if (apiErrorStatus(cause) === 403 || isExpected(cause)) {
            return;
          }
          captureException(cause, {
            tags: {
              location: "server_function",
              api_path: error.path,
              api_method: error.method,
            },
          });
        })
      ),
      Effect.catchAll((error) => Effect.die(reportableCause(error.cause)))
    )
  );
}
