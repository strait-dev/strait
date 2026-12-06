# crashpoint

Named kill points on the run, trigger, and requeue paths. The worker, the queue, and the API
call `Hit(name)` at each point; the crash harness in `internal/crash` arms points to kill a
process there.

## Interface

- `Hit(name string)`: a no-op in a normal build. Built with `-tags crash`, it kills the
  process with SIGKILL when `STRAIT_CRASHPOINTS` arms `name` and a random draw falls under
  its probability. Before the kill it writes `strait crashpoint hit: <name>` to stderr.
- `Enabled`: `true` only in a crash build.
- `Names()` and the point constants:

| Constant | Name | Where |
|---|---|---|
| `WorkerAfterClaim` | `worker.after_claim` | after the executor claimed a batch, before the pool gets it |
| `WorkerBeforeDispatch` | `worker.before_dispatch` | run is `executing`, before the endpoint call |
| `WorkerAfterDispatch` | `worker.after_dispatch` | endpoint replied, result not saved |
| `WorkerBeforeComplete` | `worker.before_complete` | before the terminal completion write |
| `WorkerAfterComplete` | `worker.after_complete` | after the terminal completion write committed |
| `WorkerBeforeRetrySchedule` | `worker.before_retry_schedule` | before a failed attempt's retry is scheduled |
| `WorkerAfterRetrySchedule` | `worker.after_retry_schedule` | retry row written, run not back to `queued` |
| `QueueBeforeReadyEvent` | `queue.before_ready_event` | inside the enqueue transaction: run row written, PgQue ready event not sent |
| `APIBeforeIdempotencyComplete` | `api.before_idempotency_complete` | request succeeded under a pending idempotency key, result not saved on the key |
| `QueueBeforeEnqueueExisting` | `queue.before_enqueue_existing` | a run already moved back to `queued` (worker requeue, worker disconnect recovery, replay), ready event not sent |

- `Parse(spec)` (crash build): reads the spec. Entries are comma separated `name=probability`
  with probability in [0, 1]; a bare name means 1; `*` sets every point; a later entry
  overrides an earlier one, so `*=0.01,worker.after_claim=0.5` raises one point.

## Hides

How the spec is read (once, on the first `Hit`) and how the kill is sent.

## Seams

One real seam chosen at build time: `crashpoint_off.go` (`!crash`) and `crashpoint_on.go`
(`crash`).

## Edges

Called by `internal/worker`, `internal/queue` (enqueue and re-sending a ready event), and
`internal/api` (idempotency middleware). Read by `internal/crash` for the names and the hit marker.
Imports only the standard library.

## Data

None.

## How it works

1. The first `Hit` parses `STRAIT_CRASHPOINTS`.
2. Each `Hit` looks up its point, draws a random number, and on a hit writes the marker
   line and sends SIGKILL to its own process.

## Invariants and gotchas

- A bad spec (unknown name, bad probability) exits the process with code 2 on the first
  `Hit`, so a typo never turns the kills off silently.
- A normal build compiles `Hit` to an empty function: no environment read, no cost.
- The crash build uses `syscall.Kill` and so builds on Unix only.

## Testing

`crashpoint_off_test.go` proves the no-op with every point armed. `crashpoint_on_test.go`
(`-tags crash`) tests `Parse` and re-runs its own test binary to prove the SIGKILL, the
marker line, unarmed points, and the bad-spec exit.

## Changing it

A new point needs its constant, an entry in `Names()`, this table, and its call site. The
crash harness picks it up through `*`.
