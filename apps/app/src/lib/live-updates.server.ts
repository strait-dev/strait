import { Effect } from "effect";
import {
  type ApiClientError,
  apiResponseEffect,
} from "@/lib/api-client.server";
import { runPromiseUnwrapped } from "@/lib/run-unwrapped";
import { captureException } from "@/lib/sentry";

const EVENT_STREAM = "text/event-stream";

const refused = (status: number) =>
  new Response(null, { status, headers: { "Cache-Control": "no-store" } });

/** What the browser is told. The words of the API stay on the server. */
function refusalStatus(error: ApiClientError): number {
  if (error.reason === "no_session") {
    return 401;
  }
  const status = error.status ?? 502;
  return status < 500 || status === 503 ? status : 502;
}

/**
 * Passes the activity of the active project on to the browser. The request to
 * the API carries the token of the signed-in person, which stays on the server,
 * and it ends when the browser goes away.
 */
export async function liveUpdatesResponse(request: Request): Promise<Response> {
  // Another site must not open streams with the cookie of a person.
  const site = request.headers.get("sec-fetch-site");
  if (site !== null && site !== "same-origin") {
    return refused(403);
  }

  return await runPromiseUnwrapped(
    apiResponseEffect(
      "/v2/activity/stream",
      {},
      { accept: EVENT_STREAM, signal: request.signal }
    ).pipe(
      Effect.map(
        (stream) =>
          new Response(stream.body, {
            headers: {
              "Content-Type": EVENT_STREAM,
              "Cache-Control": "no-store, no-transform",
              // A proxy that collects the answer would hold the updates back.
              "X-Accel-Buffering": "no",
            },
          })
      ),
      Effect.catchAll((error) =>
        Effect.sync(() => {
          const status = refusalStatus(error);
          if (status === 502 && !request.signal.aborted) {
            captureException(error, { tags: { feature: "live-updates" } });
          }
          return refused(status);
        })
      )
    )
  );
}
