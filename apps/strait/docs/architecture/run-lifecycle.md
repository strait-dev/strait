# Run lifecycle

The states a job run passes through, the moves between them, and the reason a run that failed
records. Words come from the [glossary](../glossary.md). The rules live in
[`internal/domain`](../../internal/domain/README.md) (`run_state.go` and `failure_reason.go`);
this file covers who makes each move.

## States

| State | Kind | Meaning |
|---|---|---|
| `scheduled` | open | Due at `scheduled_at`, not yet claimable. |
| `queued` | open | Claimable, or waiting for its retry time. |
| `running` | open | Claimed by an engine process, which is calling customer code. |
| `waiting` | open | Held on an event or on child runs. |
| `paused` | open | Held by an operator. |
| `completed` | final | The work succeeded. |
| `failed` | final, failure | The work failed and the run was not dead-lettered. |
| `timed_out` | final, failure | The run stopped waiting because its event did not arrive in time. |
| `expired` | final | The run was not claimed before its time to live ran out. |
| `canceled` | final | A caller canceled the run. |
| `dead_letter` | final, failure | No further attempt will be made. The run can be replayed. |

## Moves

| From | To |
|---|---|
| `scheduled` | `queued`, `canceled`, `expired` |
| `queued` | `running`, `canceled`, `expired` |
| `running` | `waiting`, `paused`, `completed`, `failed`, `timed_out`, `canceled`, `dead_letter`, `queued` |
| `waiting` | `running`, `queued`, `timed_out`, `canceled` |
| `paused` | `queued`, `canceled` |

A final state has no move. Replaying a dead letter (`store.ReplayDeadLetterRun` and the bulk
form) is the one exception: it puts the same run back to `queued` at attempt 1 and clears its
error and failure reason. `POST /v1/runs/{runID}/replay` does not move the old run; it creates a
new one, from a run that is `failed`, `timed_out`, or `dead_letter`.

A claim does not rewrite the run's stored state: `job_run_state` still says `queued` while
`job_run_active_claims` holds the claim, and the `job_run_read_state` view reports `running`.
Read the state through the view or `store`, never from one table.

## Who makes each move

| Move | Made by |
|---|---|
| `scheduled` to `queued` | The delayed poller, when the run is due. |
| `queued` to `running` | The queue claim. |
| `running` to `completed` | The executor, or the SDK `complete` call. |
| `running` to `queued` | A retry, a snooze (the call could not be made yet), a restart, or the reaper after a lost heartbeat. |
| `running` to `waiting` | The SDK `wait-for-event` call, or `spawn` with `await_completion`. |
| `waiting` to `queued` | The event arriving, or the last child run ending. |
| `waiting` to `timed_out` | The reaper, when the event does not arrive in time. |
| `running` to `paused`, `paused` to `queued` | The pause and resume calls. |
| `scheduled` or `queued` to `expired` | The reaper. |
| any open state to `canceled` | A cancel call. |

SDK `complete` and `fail` on a `waiting` run answer `409`: the run has to be running again first.

## Failure reasons

A run in `failed` or `dead_letter` has a `failure_reason`; a run in any other state has none.
The database enforces both, and `code_changed` is allowed on `dead_letter` only.

| Reason | Recorded when | Retried |
|---|---|---|
| `job_error` | The target answered `408`, `425`, `429`, or a `5xx`; the call ran out of time; the result was unusable; a worker or the SDK reported a failure. | Yes |
| `unreachable` | The target could not be reached, or no worker was available. | Yes |
| `crash` | The attempt's heartbeat was lost, or a worker reported the task abandoned. | Yes |
| `system_error` | Strait could not run the attempt. | See below |
| `non_retryable` | The target answered with a `3xx` or another `4xx`, or the outbound address guard refused it. | Never |
| `code_changed` | The code a waiting run would resume no longer matches. No path records it today. | Never |

`failure_reason` is also the label on `strait_dispatch_attempts_total`, a filter on
`GET /v1/runs`, and a field of the on-failure trigger payload.

## How a failed attempt ends

1. An attempt that fails with a reason that allows a retry, with attempts left, goes back to
   `queued` with its next attempt number and a retry time. The run records no failure reason yet.
2. Otherwise the run ends `dead_letter` with the reason. This includes a last attempt that timed
   out, a lost heartbeat on the last attempt (`crash`), and a job whose poison pill threshold
   is reached.
3. A platform failure (`system_error`) ends the run `dead_letter` without spending another
   attempt: a missing job, a permanent dispatch setup error, or too many snoozes
   (`MAX_SNOOZE_COUNT`). A setup error that may pass is snoozed instead.
4. The SDK `fail` call, and a worker result handled with no executor attached, end the run
   `failed` with `job_error`.

### Dead-letter cap

The executor checks the cap before it dead-letters a run (`internal/worker/dlq_cap.go`).
Under `drop_oldest` the oldest visible dead letter is hidden to make room. Under `reject` the
run ends `failed` with the same reason, and its error starts with `dlq overflow`. A cap check
that errors lets the run be dead-lettered. The reaper's and the gRPC gateway's own
dead-letter writes do not check the cap.

## Pipeline steps

`internal/workflow` maps the end of a job run onto its step: `completed` completes the step and
keeps the result, `canceled` cancels it, and `failed`, `dead_letter`, `timed_out`, and
`expired` fail it with the run's error.

## Changing it

A new state, move, or reason changes `internal/domain`, the `CHECK` constraints in
`migrations/000004_runs.up.sql`, the state names written in the triggers and functions of that
file and `000003_jobs.up.sql`, and this file.
`internal/store/run_state_check_integration_test.go` compares the constraints with the domain
lists.
