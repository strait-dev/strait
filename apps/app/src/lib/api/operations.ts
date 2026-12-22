/**
 * The types of the calls to the Strait API. They are read from the generated
 * `schema.d.ts`, so a path, a field or an answer that the API changes fails
 * `bun run typecheck` at the call.
 */
import type { paths } from "@/lib/api/schema";

export type ApiMethod = "GET" | "POST" | "PUT" | "PATCH" | "DELETE";

type Json<Content> = Content extends { "application/json": infer Body }
  ? Body
  : undefined;

/** The operation of a path and a method. */
type OperationOf<Path, Method extends ApiMethod> = Path extends keyof paths
  ? paths[Path][Lowercase<Method>]
  : never;

/** Every path that has the method. */
export type ApiPath<Method extends ApiMethod> = {
  [Path in keyof paths]: OperationOf<Path, Method> extends {
    responses: unknown;
  }
    ? Path
    : never;
}[keyof paths] &
  string;

type SegmentNames<Path extends string> =
  Path extends `${string}{${infer Name}}${infer Rest}`
    ? Name | SegmentNames<Rest>
    : never;

type QueryOf<Operation> = Operation extends { parameters: { query?: infer Q } }
  ? Q
  : never;

/** A query goes out as text, so a number or a boolean may stand for one. */
type QueryValues<Query> = {
  [Name in keyof Query]?: string extends Query[Name]
    ? string | number | boolean
    : Query[Name];
};

type BodyOf<Operation> = Operation extends {
  requestBody?: { content: infer Content };
}
  ? Json<Content>
  : undefined;

type RequiresBody<Operation> = Operation extends {
  requestBody: { content: unknown };
}
  ? true
  : false;

type SuccessOf<Responses> = {
  [Status in keyof Responses]: Status extends 200 | 201 | 202 | 204
    ? Responses[Status] extends { content: infer Content }
      ? Json<Content>
      : undefined
    : never;
}[keyof Responses];

/** The client gives an empty list where the API may send null. */
type WithList<Answer> = Answer extends {
  data: readonly (infer Item)[] | null;
  has_more: boolean;
}
  ? Omit<Answer, "data"> & { data: Item[] }
  : Answer;

/** What a call answers. */
export type ApiAnswer<Method extends ApiMethod, Path extends ApiPath<Method>> =
  OperationOf<Path, Method> extends { responses: infer Responses }
    ? WithList<SuccessOf<Responses>>
    : never;

/** The body of a call that has one. */
export type ApiRequestBody<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
> = NonNullable<BodyOf<OperationOf<Path, Method>>>;

export type SegmentOptions<Path extends string> = [SegmentNames<Path>] extends [
  never,
]
  ? { path?: undefined }
  : { path: Record<SegmentNames<Path>, string> };

type BodyOptions<Operation> =
  RequiresBody<Operation> extends true
    ? { body: BodyOf<Operation> }
    : { body?: BodyOf<Operation> };

export type ApiCallOptions<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
> = SegmentOptions<Path> &
  BodyOptions<OperationOf<Path, Method>> & {
    /** Values that are undefined or empty are left out. */
    query?: QueryValues<NonNullable<QueryOf<OperationOf<Path, Method>>>>;
    /** Sent as `X-Project-Id`. The active project of the session when left out. */
    projectId?: string;
  };

/** What a download may send: it has no body. */
export type ApiDownloadOptions<Path extends ApiPath<"GET">> =
  SegmentOptions<Path> & Pick<ApiCallOptions<"GET", Path>, "query">;

/** The options may be left out when the path and the body need nothing. */
export type ApiCallArguments<
  Method extends ApiMethod,
  Path extends ApiPath<Method>,
> =
  Record<never, never> extends ApiCallOptions<Method, Path>
    ? [options?: ApiCallOptions<Method, Path>]
    : [options: ApiCallOptions<Method, Path>];
