import { getRequestHeaders } from "@tanstack/react-start/server";
import { Data, Effect } from "effect";
import type {
  ApiAnswer,
  ApiCallArguments,
  ApiDownloadOptions,
  ApiMethod,
  ApiPath,
} from "@/lib/api/operations";
import {
  apiFailureMessage,
  REFUSED_PATH_SEGMENT,
} from "@/lib/api-error-status";
import { getAuth } from "@/lib/auth.server";
import { runPromiseUnwrapped } from "@/lib/run-unwrapped";
import {
  issueSessionToken,
  type SignedInSession,
} from "@/lib/session-token.server";

const DEFAULT_API_BASE_URL = "http://localhost:8080";
const PROJECT_ID_HEADER = "X-Project-Id";
const JSON_CONTENT_TYPE = "application/json";

function getApiBaseUrl(): string {
  return process.env.STRAIT_API_URL || DEFAULT_API_BASE_URL;
}

export type ApiClientErrorReason =
  | "no_session"
  | "session_token_error"
  | "invalid_path"
  | "session_resolution_error"
  | "network_error"
  | "http_error"
  | "response_parse_error";

/** Structured failure returned by Effect-based Go API client calls. */
export class ApiClientError extends Data.TaggedError("ApiClientError")<{
  readonly reason: ApiClientErrorReason;
  readonly message: string;
  readonly path: string;
  readonly method: ApiMethod;
  readonly status?: number;
  readonly detail?: string;
  readonly cause?: unknown;
}> {}

/** The `Error` thrown by `apiRequest`; `status` is the HTTP status of a failed API response. */
export type ApiRequestError = Error & { status?: number };

const errorStatuses = new WeakMap<Error, number>();

const errorWithStatusPrototype = Object.create(Error.prototype, {
  status: {
    configurable: true,
    get(this: Error) {
      return errorStatuses.get(this);
    },
  },
}) as Error;

/**
 * Converts a typed client failure into the legacy `Error` shape thrown by `apiRequest`.
 * The status lives behind a prototype getter for server callers. Seroval serializes
 * own properties of an Error, so neither the status nor the API client cause crosses
 * the server function boundary; browser code reads the status from the message.
 */
export function apiClientErrorToError(error: ApiClientError): ApiRequestError {
  const converted = new Error(error.message) as ApiRequestError;
  if (error.status !== undefined) {
    Object.setPrototypeOf(converted, errorWithStatusPrototype);
    errorStatuses.set(converted, error.status);
  }
  return converted;
}

/** What every call comes down to, after its types are checked. */
type SentOptions = {
  path?: Record<string, string>;
  query?: Record<string, unknown>;
  body?: unknown;
  projectId?: string;
};

const encodedRouteControlPattern = /%(?:2e|2f|5c)/i;
const routeControlCharPattern = /[/?#\\]/;

function validateRawApiPath(path: string): void {
  if (!path.startsWith("/")) {
    throw new Error("API path must be absolute");
  }
  if (path.startsWith("//")) {
    throw new Error("API path cannot be protocol-relative");
  }
  if (path.includes("?") || path.includes("#")) {
    throw new Error("API path cannot contain query or fragment syntax");
  }
  if (path.includes("\\")) {
    throw new Error("API path cannot contain backslashes");
  }
  if (encodedRouteControlPattern.test(path)) {
    throw new Error("API path cannot contain encoded route-control bytes");
  }

  for (const segment of path.split("/")) {
    if (segment === "." || segment === "..") {
      throw new Error("API path cannot contain dot segments");
    }
  }
}

export function apiPathSegment(value: string): string {
  if (!value) {
    throw new Error(`${REFUSED_PATH_SEGMENT}cannot be empty`);
  }
  if (value === "." || value === "..") {
    throw new Error(`${REFUSED_PATH_SEGMENT}cannot be a dot segment`);
  }
  if (routeControlCharPattern.test(value)) {
    throw new Error(`${REFUSED_PATH_SEGMENT}contains route-control characters`);
  }
  if (encodedRouteControlPattern.test(value)) {
    throw new Error(
      `${REFUSED_PATH_SEGMENT}contains encoded route-control bytes`
    );
  }
  return encodeURIComponent(value);
}

const PATH_PARAMETER = /\{(\w+)\}/g;

/** Puts the values in the `{name}` segments of a path of the API. */
export function fillApiPath(
  template: string,
  values: Record<string, string> = {}
): string {
  return template.replace(PATH_PARAMETER, (_match, name: string) =>
    apiPathSegment(values[name] ?? "")
  );
}

/** Build the URL with query params. */
function buildUrl(path: string, query?: Record<string, unknown>): URL {
  validateRawApiPath(path);
  const url = new URL(path, getApiBaseUrl());
  if (url.pathname !== path) {
    throw new Error("API path was normalized unexpectedly");
  }
  for (const [key, value] of Object.entries(query ?? {})) {
    // The API reads a list as its name once for each value.
    for (const item of Array.isArray(value) ? value : [value]) {
      const text = String(item ?? "");
      if (text !== "") {
        url.searchParams.append(key, text);
      }
    }
  }
  return url;
}

function buildUrlEffect(
  template: string,
  method: ApiMethod,
  options: SentOptions
): Effect.Effect<URL, ApiClientError> {
  return Effect.try({
    try: () => buildUrl(fillApiPath(template, options.path), options.query),
    catch: (cause) =>
      new ApiClientError({
        reason: "invalid_path",
        message: cause instanceof Error ? cause.message : "Invalid API path",
        path: template,
        method,
        cause,
      }),
  });
}

/** Parse an error response body into a human-readable detail string. */
function parseErrorDetail(text: string): string {
  try {
    const parsed: unknown = JSON.parse(text);
    if (parsed && typeof parsed === "object") {
      const record = parsed as Record<string, unknown>;
      const detail = record.error ?? record.message ?? record.detail;
      if (typeof detail === "string") {
        return detail;
      }
      if (detail !== undefined) {
        return JSON.stringify(detail);
      }
      return JSON.stringify(parsed);
    }
    return typeof parsed === "string" ? parsed : text;
  } catch {
    return text;
  }
}

type PersonCredentials = { token: string; activeProjectId?: string };

/**
 * The token and the active project of the person who sent the current request.
 * The session is read again for each call, so that a sign-out counts at once.
 * Without a session the call fails: nothing else may call the API for a person.
 */
function personCredentialsEffect(
  path: string,
  method: ApiMethod
): Effect.Effect<PersonCredentials, ApiClientError> {
  const failWith =
    (reason: ApiClientErrorReason, message: string) => (cause?: unknown) =>
      new ApiClientError({ reason, message, path, method, cause });

  return Effect.gen(function* () {
    const session = yield* Effect.tryPromise({
      try: async () =>
        (await (
          await getAuth()
        ).api.getSession({
          headers: getRequestHeaders(),
        })) as SignedInSession | null,
      catch: failWith("session_resolution_error", "Unable to read the session"),
    });
    if (!(session?.user && session.session)) {
      return yield* Effect.fail(failWith("no_session", "Unauthorized")());
    }
    const token = yield* Effect.tryPromise({
      try: () => issueSessionToken(session),
      catch: failWith(
        "session_token_error",
        "Unable to sign a session token for the Strait API"
      ),
    });
    return {
      token,
      activeProjectId: session.user.activeProjectId || undefined,
    };
  });
}

function responseTextEffect(
  response: Response,
  path: string,
  method: ApiMethod
): Effect.Effect<string, ApiClientError> {
  return Effect.tryPromise({
    try: () => response.text(),
    catch: (cause) =>
      new ApiClientError({
        reason: "response_parse_error",
        message: `API ${method} ${path} error response could not be read`,
        path,
        method,
        cause,
      }),
  });
}

/** A list with nothing in it may come as null. The pages get an empty list. */
function withList(body: unknown): unknown {
  return typeof body === "object" &&
    body !== null &&
    "has_more" in body &&
    "data" in body &&
    body.data === null
    ? { ...body, data: [] }
    : body;
}

function responseBodyEffect(
  response: Response,
  path: string,
  method: ApiMethod
): Effect.Effect<unknown, ApiClientError> {
  if (response.status === 204) {
    return Effect.void;
  }
  return Effect.tryPromise({
    try: async () => withList(await response.json()),
    catch: (cause) =>
      new ApiClientError({
        reason: "response_parse_error",
        message: `API ${method} ${path} JSON response could not be parsed`,
        path,
        method,
        cause,
      }),
  });
}

type SentInit = { accept?: string; signal?: AbortSignal };

/** Sends one request as the signed-in person and gives the answer unread. */
function sendEffect(
  method: ApiMethod,
  template: string,
  options: SentOptions = {},
  init: SentInit = {}
): Effect.Effect<{ response: Response; path: string }, ApiClientError> {
  return Effect.gen(function* () {
    const url = yield* buildUrlEffect(template, method, options);
    const path = url.pathname;
    const person = yield* personCredentialsEffect(path, method);
    const projectId = options.projectId ?? person.activeProjectId;

    const headers: Record<string, string> = {
      Authorization: `Bearer ${person.token}`,
      "Content-Type": JSON_CONTENT_TYPE,
    };
    if (init.accept) {
      headers.Accept = init.accept;
    }
    if (projectId) {
      headers[PROJECT_ID_HEADER] = projectId;
    }

    const response = yield* Effect.tryPromise({
      try: () =>
        fetch(url.toString(), {
          method,
          headers,
          body:
            options.body === undefined
              ? undefined
              : JSON.stringify(options.body),
          ...(init.signal ? { signal: init.signal } : {}),
        }),
      catch: (cause) =>
        new ApiClientError({
          reason: "network_error",
          message: `API ${method} ${path} request failed`,
          path,
          method,
          cause,
        }),
    });

    if (response.ok) {
      return { response, path };
    }
    const detail = parseErrorDetail(
      yield* responseTextEffect(response, path, method)
    );
    return yield* Effect.fail(
      new ApiClientError({
        reason: "http_error",
        message: apiFailureMessage(
          method,
          path,
          response.status,
          detail,
          response.headers.get("Retry-After")
        ),
        path,
        method,
        status: response.status,
        detail,
      })
    );
  });
}

/** Sends one request as the signed-in person and reads the answer. */
function answerEffect(
  method: ApiMethod,
  template: string,
  options: unknown
): Effect.Effect<unknown, ApiClientError> {
  return sendEffect(method, template, options as SentOptions | undefined).pipe(
    Effect.flatMap(({ response, path }) =>
      responseBodyEffect(response, path, method)
    )
  );
}

/**
 * Calls the Strait API as the signed-in person. Every call for a person goes
 * through here and carries their session token. The method and the path pick
 * the types of the rest from the generated schema.
 *
 * The body is cast to `never`, which fits every answer and spares the compiler
 * the union of all of them.
 */
export function apiRequestEffect<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
>(
  method: Method,
  path: Path,
  ...[options]: ApiCallArguments<Method, Path>
): Effect.Effect<ApiAnswer<Method, Path>, ApiClientError> {
  return answerEffect(method, path, options) as Effect.Effect<
    never,
    ApiClientError
  >;
}

/**
 * Like `apiRequestEffect` for an answer that is passed on and not read: a
 * download or a stream of events.
 */
export function apiResponseEffect<Path extends ApiPath<"GET">>(
  path: Path,
  options: ApiDownloadOptions<Path>,
  init?: SentInit
): Effect.Effect<Response, ApiClientError> {
  return sendEffect("GET", path, options as SentOptions, init).pipe(
    Effect.map(({ response }) => response)
  );
}

/** `apiRequestEffect` as a promise. */
export function apiRequest<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
>(
  method: Method,
  path: Path,
  ...[options]: ApiCallArguments<Method, Path>
): Promise<ApiAnswer<Method, Path>> {
  return runPromiseUnwrapped(
    answerEffect(method, path, options).pipe(
      Effect.catchAll((error) => Effect.die(apiClientErrorToError(error)))
    )
  ) as Promise<never>;
}
