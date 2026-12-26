# dispatch

Dispatch owns the call into customer code: the HTTP request to an endpoint and the assignment
to a connected worker. It decides what leaves Strait with a call, how much may come back, and
which typed error describes a failure. `worker` calls it for every attempt. It never changes run
state.

## Interface

- `Call(ctx, target, payload, opts) (Result, error)` makes one attempt. `Options.Key` is
  required. `ctx` is the only bound on the attempt. `Options.Deadline` only tells the target about it, and
  is zero for a call that has none. `Options.Resume` is what earlier attempts left, for a worker: an HTTP call has it in
  its headers.
- `CallWorkflowWorker` sends the call of a workflow run to a worker, with the errors of `WorkerTarget`.
- `Fallback(ctx, target, payload, opts, primaryErr)` makes the second call of an attempt. Pass
  a context the primary call has not spent.
- `Target` has one method, `Send`. `HTTPTarget` and `WorkerTarget` implement it.
- `Result.WorkerTask` is the typed result a worker answered ([`workertask`](workertask/README.md)),
  nil when no worker did. It stays set next to the error of a failed task.
- `EndpointKey` names an endpoint of a project and, for a job of an environment, of that environment, by a hash of its
  URL. `GuardCache` holds the state of the guards under that key. `store.ListBusyJobWindows` builds the same key in
  SQL. The circuit itself is a database row the worker keeps.
- `NewHTTPClient` builds the only client that may call a customer endpoint.

Errors, tested with `errors.Is` and `errors.As`:

| Error | Meaning |
| --- | --- |
| `ErrCallTimedOut` | The call ran out of time, connecting or waiting. |
| `ErrTargetUnreachable` | The target was not reached or went away before it answered. |
| `TargetRejectedError` | The target answered and did not accept the call. `Retryable` says whether another attempt can help. `Declared` is the typed error the customer's code answered with, and decides over the status. |
| `ErrTargetBlocked` | The SSRF guard refused the address. Nothing was sent. |
| `ErrNoWorkerAvailable` | No connected worker can take the call. Nothing was sent and no attempt is spent. |
| `ErrNoWorkerForJob` | Also an `ErrNoWorkerAvailable`: the queue has workers, but none of them runs the job. |
| `ErrCallNotSent` | The call was offered to workers and reached none. It spends no attempt. |
| `ErrWorkerLost` | Also an `ErrTargetUnreachable`: the worker went away after it was sent the call. |
| `ErrCallRequeued` | Also an `ErrTargetUnreachable`: the worker was lost, and its gateway already put the run back in the queue. |
| `ErrBadResult` | The output does not match the result schema. It is not returned. |
| `ErrUnstorableResult` | The output is JSON that PostgreSQL cannot hold. The caller checks it where the row of the run takes it. |
| `ErrBadReference` | The answer refers to a value that is malformed, missing, not the run's own, or of another size or hash. |
| `SetupError` | The call could not be built, so nothing was sent. It never counts against the target. |

`NotReached` reads the error of an HTTP client for a caller that makes its own calls, as the workflow engine does: nobody
was there to answer, a dial that timed out included.

`Call` sets `Result.NotSent` for the four errors that say nothing was sent (`ErrTargetBlocked`,
`ErrNoWorkerAvailable`, `ErrCallNotSent`, `SetupError`), so the executor does not record a call that was never made.

## Hides

The header names, what a call signs, the run token format, redirect handling, the size limits,
the shape of transport errors, and how the worker plane reports a lost worker.

## Seams

`Target` is the seam, with two adapters: HTTP and worker. `Workers` is the part of the worker plane `WorkerTarget` uses, with three
adapters: `workers.WorkerDispatcher` for the streams of this process, `workers.Sender` for those of
others, and `workers.LocalFirst`, which prefers the first to the second.

## Edges

Imports `workers` (the worker plane), `workertask`, `crypto`, `domain`, `httputil`, `publicid`, `store` and `telemetry`.
Imported by `worker`, `workflows`, `pipelines` and `cmd/strait`. `workers` cannot import this package: both sign with `crypto.SignRequest`, the
worker plane receives the idempotency key on the context, and it answers with a
`workertask.Result`.

## Data

None. Circuit and health rows are written by `worker` through `store`, keyed by `EndpointKey`.

## How it works

1. The caller builds a `Target` from the job and `Options` from the run.
2. `Call` refuses a missing key, and a context that is already past its deadline. The attempt time is the caller's: `worker` puts the attempt
   timeout, cut short by the run timeout, on the context.
3. `HTTPTarget` refuses a call with no signing secret or run token key, writes the job headers,
   then the headers Strait owns, signs the bytes it sends, and POSTs once. The run token carries
   `Options.Attempt` and `Options.Claim`, so the caller takes both from the claimed run.
4. The answer is read up to `MaxResponseBytes`. A non-2xx status or a longer body is a
   `TargetRejectedError`.
5. `Call` checks a non-empty output against the result schema.

A payload in object storage (`Options.PayloadRef`) is sent as the JSON of its reference, with
`ValueRefContentType` over HTTP and in `payload_ref` to a worker. An answer of that content type, or a worker's
`output_ref`, comes back as `Result.OutputRef`, with its shape checked. Dispatch does not know whether the value
exists: the caller takes it, and checks its bytes against the result schema.

## Invariants and gotchas

- **An endpoint gets public ids** in `X-Run-Id` and `X-Job-Id`, and the signature covers the run id of the header. The
  run token and the idempotency key are made from the UUID.
- Every call for one run carries one idempotency key: retries, the fallback, a worker
  assignment and a redelivery. Dispatch never makes a new one. The endpoint deduplicates.
- No call leaves without a signature (HTTP) or a run token (HTTP and worker).
- Headers Strait owns are written after job secrets, so a secret name cannot replace them.
- A declared error counts only with the content type `DeclaredErrorContentType`, so an API that answers JSON
  of the same shape changes nothing. One that cannot be read declares nothing.
- A reference counts only with the content type `ValueRefContentType`, for the same reason. It is never used as an
  address.
- A redirect is an answer. `Location` is removed before `net/http` reads it, because its parse
  error quotes the value. `NewHTTPClient` installs the remover once, around the guarded transport
  (`httputil.WithoutRedirectLocation`); `HTTPTarget.Send` makes no copy of the client.
- An `HTTPTarget` whose client is nil or has no transport is refused with a permanent `SetupError`
  (`ErrNoHTTPTransport`): `net/http` would use `http.DefaultTransport`, which has no SSRF guard.
- Error text never holds the request URL, the response body, or a header value.
  `TargetRejectedError.Body` keeps a capped copy of an error body for debugging only.
- An answer over the limit fails the attempt. It is never cut and stored.
- A DNS failure is unreachable and retried; an address the guard refuses is blocked.
- `HTTPTarget.Send` emits a `dispatch.http` span; a failed send records the code of its error and no text.
  The request carries that span in `Traceparent` and `Tracestate`, in the trace the run was stored with.
  The Sentry headers come from the run metadata.
- `GuardCache` keeps only "allowed", so a recovered endpoint is not held back by the cache.

## Testing

Unit tests use an in-memory target (`fake_test.go`), `httptest` servers and a fake `Workers`. The integration test runs
an executor against PostgreSQL and scans logs, run rows and events for secret values. Scenario
IDs use the `DISP` prefix.

## Changing it

A new header, error or limit changes the callers in `worker`, this file, and the endpoint pages
in `apps/docs`. A change to the signature is a change to `crypto` and to the vectors the
SDKs verify against.
