# Run lifecycle

The states a job run passes through, the moves between them, and the reason a run that failed
records. Words come from the [glossary](../../../../GLOSSARY.md). The rules live in
[`internal/domain`](../../internal/domain/README.md) (`run_state.go` and `failure_reason.go`);
this file covers who makes each move.

## States

| State | Kind | Meaning |
|---|---|---|
| `scheduled` | open | Due at `scheduled_at`, not yet claimable. |
| `queued` | open | Claimable, or waiting for its retry time. |
| `running` | open | Claimed by an engine process, which is calling customer code. |
| `waiting` | open | Held on an event or on child runs, held on the job's dependencies, or snoozed until a wake time. |
| `paused` | open | Held by an operator, or by a [cost budget](#cost-budgets). |
| `completed` | final | The work succeeded. |
| `failed` | final, failure | The work failed and the run was not dead-lettered. |
| `timed_out` | final, failure | The run timeout passed, or an awaited event did not arrive in time. |
| `expired` | final | The run did not start before its start deadline. |
| `canceled` | final | A caller canceled the run. |
| `dead_letter` | final, failure | No further attempt will be made. The run can be replayed. |

## Moves

| From | To |
|---|---|
| `scheduled` | `queued`, `canceled`, `expired` |
| `queued` | `running`, `canceled`, `expired`, `timed_out` |
| `running` | `waiting`, `paused`, `completed`, `failed`, `timed_out`, `canceled`, `dead_letter`, `queued` |
| `waiting` | `running`, `queued`, `timed_out`, `canceled` |
| `paused` | `queued`, `canceled`, `timed_out` |

This is the table of a job run. `domain.NextRunStatesOf` gives the table of each kind:

- A workflow or agent run also moves from `queued` and `waiting` to `paused`, and from `paused` to
  `waiting`, because an operator can pause it while it waits for something.
- A pipeline run starts `running` and is never queued: it has only `running`, `paused`, `completed`,
  `failed`, `timed_out` and `canceled`, and moves between `running` and `paused`.

A final state has no move. A finished run is never written again, so its record stays as it was.

## Replay

Replaying a run creates a new one linked to it by `replay_of_run_id`, from a run in any final
state. The new run starts at attempt 1 with the same payload, priority, tags, concurrency key and
root run, on the same job version or a chosen newer one. It takes no idempotency key, and its
`triggered_by` is `replay`. `POST /v1/runs/{runID}/replay` can be called again and makes another
run each time.

The dead letter queue is the `dead_letter` runs that no run was replayed from. The dead-letter
replay routes (`/dlq-replay`, the bulk form, and the admin route) take a run out of it once:
`store.ReplayDeadLetter` locks the original and creates the new run in one transaction, and a
second replay of the same dead letter is refused with 409. Queue depth, caps, alerts, and the
dead letter lists count only what is still in the queue.

## The version of a run

A run is pinned to one version of its job when it is inserted: the version its caller named, or
the one the job's canary picks, or the current one. The pick is part of the insert statement
(`store.PrepareRunInsert` and its batch form `store.InsertRuns`), so every way of creating a run is routed. It hashes the idempotency
key, or the run id when there is none (`domain.CanaryBucket`). A canary's target is the job's
current version when it starts. A rolled back canary keeps new runs on its source version until
the job is edited; a completed one has no further effect.

## Rows a run owns

A run is one row in `runs`, and `runs.state` is its state.

| Table | Holds |
|---|---|
| `runs` | The run: state, failure reason, attempt number, retry time, and the current claim generation. `index_state` is `state` with `queued` and `running` folded into `active`, or `pipeline_` and the state for a pipeline run; Postgres computes it, and the state indexes name it (see [What an index costs a run](#what-an-index-costs-a-run)). |
| `run_attempts` | One row per attempt: the claim generation that opened it, its last heartbeat, the length of its lease, and its outcome. |
| `run_slots` | One row per `running` run. Concurrency limits count these rows, and the counts of queued and of running runs start from them (see [Counting queued and running runs](#counting-queued-and-running-runs)). |
| `run_parked` | One row per `queued` run whose job had no room for it (see [Parked runs](#parked-runs)). |
| `run_events` | The timeline, including one `state_changed` event per move with `from`, `to`, `attempt`, `failure_reason`, and the retry time when the move set one. A claim writes its event only for a run in debug mode: `run_attempts` holds when each attempt started. |
| `run_timeline_counts` | How many events count against the timeline's cap and how many it dropped. Claims outside debug mode and the move that ends a run are not counted. |
| `run_chains` | One row per run that ended with a job or pipeline to chain to and whose chain has not started yet (see [Job chaining](#job-chaining)). |
| `run_child_waits` | For a run that started others: how many it has spawned or continued into, how many of its waits for children are open, and the claim generation they belong to. |

A move is one statement: it changes the run only if the run is still in the state the caller
saw, and in the same statement opens or closes the attempt, takes or frees the slot, adds the
timeline event, and publishes `run.state_changed` to the
[event outbox](data-and-tenancy.md#the-event-outbox). A move into a final state also cancels the
event waits of the run and clears its retry time, and records the chain of a run that has one
(see [Job chaining](#job-chaining)). A move into `queued` cancels the waits the run
opened for children it spawned, so an expired one cannot end a run that has resumed. A sent event
marks its wait and queues the run in one transaction. As a backstop, the reaper queues a waiting run
whose event arrived but never resumed it, only while the run is still on the start that opened that
wait (`store.ResumeFromReceivedWait`). A run created while its job's dependencies are unmet is stored
`waiting` and never started, with no wake time. The process that ends the dependency's run queues
it after its commit (`pipelines.StepCallback.OnJobRunTerminal`); a dependency-release sweep under one
leader lock repairs what that pass loses, whether the process stopped before it, the run was
inserted after it listed, or more than 1000 older held runs hid it (`scheduler.DependencyRelease`,
every 5 seconds, `store.ListHeldRuns`). An event wait that expires is marked `timed_out` in the
transaction that ends the run it holds (the timer leader, `TimerDriver.timeOutWaits`), so a crash
leaves both, with their timer, for the next leader. Every transaction that writes both a run and one of its waits locks the run's row
first. A move that changes nothing returns a conflict. A run keeps its first 10,000 timeline events; one
`timeline_truncated` event follows them and later ones are only counted, except the move that ends the
run, which is always written.

Many runs can move in one statement (`store.MoveRuns`). Each keeps its own conditions, so a run
that moved on fails alone and the others move. The executor writes the runs that finish at about
the same time this way, with their webhook deliveries and closed endpoint circuits in the same
statement; a run that finishes while no write is under way is written at once, and otherwise waits
at most `WORKER_COMPLETION_WINDOW`. The reaper moves everything one pass finds in one statement.
A statement fails as a whole, so when one does, its runs are written one at a time.

A statement that holds several runs locks `runs` rows in id order, then their open
`run_attempts` rows in run id order, and only then writes. A move fenced on a silent heartbeat
takes its rows in the same order, and the heartbeat batch locks its attempts in run id order
before it updates them. A heartbeat of one run holds only the attempt its update writes, so it takes
no explicit lock. Anything else that locks several of these rows follows the order, or the two can
deadlock (`specs/lockorder`).

A move that ends a child run closes only the wait its parent opened for that child, and counts
it off `run_child_waits`. The move that closes the last one queues the parent, in the same
statement, so every path that ends a run resumes the parent and a crash leaves neither half done.
A child nobody awaits changes nothing, and a parent that also waits for an event stays waiting.
Only direct children count. The end of an awaited child locks the counter, then the parent row,
then the wait; a spawn takes the first two in the same order, and a move of the parent the last
two. The statement that ends the child takes the counter before the child it moves, and a bulk
statement also the parent row with the runs it moves in id order, so a bulk move of a parent and
its child cannot wait for it (`runChildEndCounters`, `runChildEndLocks`, `specs/lockorder`). A spawn or continuation reads the number started from the row it locks and holds it to
`max_child_runs`.

Closing the waits of a run reads only the open waits of the run that moved, through the partial
index `idx_event_triggers_job_run_waiting`, and only when the move reaches a final state or queues
a run whose counter says it still awaits children. Any other move of a run that holds tens of
thousands of waits costs the same as a move of any other run; the statement is written so the
planner never estimates the waits from the table's skewed per-run row counts. `end_awaited_child` is declared `ROWS 1`: its
default estimate of 1,000 rows made the planner build every move for a thousand queued parents,
which cost a move that ends no awaited child about 70 percent more.

Moves and logged events count against that cap through the same `run_timeline_counts` row, so it
holds between them. Logging an event locks the run to check the attempt and the claim, and does
not write it.

A run starts only in a live project. The statement that creates a run, and the transaction that
replays a dead letter, hold the project row (`FOR KEY SHARE`) until they commit, and deleting a project
takes that row `FOR UPDATE` before it looks for unfinished runs. So a delete either finds the run
and is refused, or the run is refused.

## Writes per run

What one run of a plain HTTP job costs the database, from trigger to completion, measured on
the real binary at 50 triggers per second (`test/loadtest`, `TestP3WritesPerRun`, which also reports
transactions, rows and WAL bytes per run). The row counts are inserts plus updates plus deletes per run.

| Step | Transaction and statement | Rows | Why | Can it merge? |
|---|---|---|---|---|
| Trigger | One statement inserts the `queued` run with its `run.created` outbox event (`runInsertEffects`); the queue's ready event is written by the trigger gate in `internal/queue` | `runs` 1, `event_outbox` 1, ready event 1 | The run, its announcement and its queue entry are written together or not at all. | Done for the run. The gate is the trigger transaction work. |
| Usage and cost | Usage counters and the cost ledger, in their own transactions | `usage_daily`, `usage_lease_stripes`, `billing_cost_events` about 1 each | Limits and cost reporting. | Owned by the cost work. |
| Trigger | The audit entry of the trigger, appended by the API drainer in its own transaction | `record_entries` 1, `record_heads` 1 (updated), `record.appended` 0.6 (batched) | The Record chain is written outside the request, in batches. | Batched by the drainer and by the chain allocation work. |
| Claim and start | One statement moves `queued` to `running` and opens the attempt, takes the slot, and publishes `run.state_changed` | `runs` 1 (updated, HOT), `run_attempts` 1, `run_slots` 1, `event_outbox` 1 | A claim is the start: there is no separate start move. The timeline event is written only in debug mode. | Done. |
| Queue | PgQue receive, acknowledge and tick transactions, shared by the batch they carry | about 4 transactions per run, no run row | The queue is its own log. | Not here. |
| Complete | The executor's batch statement moves `running` to `completed` and closes the attempt, frees the slot, writes the timeline event, and publishes `run.state_changed` | `runs` 1 (updated), `run_attempts` 1 (updated, HOT), `run_slots` 1 (deleted), `run_events` 1, `event_outbox` 1 | Runs that finish together share one statement. | Done. |
| Relay | One pass reads the batch and writes its sink rows, the run's audit entries in one append (which writes no `record.appended` event of its own), `run_stats`, and one mark of every event | `event_outbox` 1 update per event, `record_entries` 2, `record_heads` 1, `run_stats` 1 (HOT) | Every event is written once and marked once. | A pass after a burst that read less than a batch is not repeated. |

One run costs three outbox events of its own (`run.created` and two `run.state_changed`), plus a share
of the `record.appended` events that carry the API's audit entries to a log drain. The relay's own
entries do not write one. A run update is a claim and a completion: a start is never a third write.
A run that logs nothing and is tried once has no `run_timeline_counts` row. The row keeps the cap of 10,000
events exact between moves and logged events (the logged ones lock the run and do not write it), and
counting the moves on `runs` instead would make the check at the cap read two counters from different
snapshots, so it is left as it is.

### What an index costs a run

A table that a run updates twice writes a new row version and an entry in every index each time,
unless the update is HOT, and an update is HOT only when no index names a column it changes. This
includes a column in the predicate of a partial index. So an index is kept only for a query that reads
it, and the reader is named in the migration that drops one. The table says what the plain HTTP path wrote
before and what it writes now.

| Table | Before | Now | What was dropped and why |
|---|---|---|---|
| `runs` | a claim non-HOT, an entry in every index of the table that holds the run | HOT, page filled to 50 percent | Nothing was dropped. The eight indexes that named `state` name `index_state`, which a claim does not change. A completion still writes its entries. A plain run writes about 5 fewer index entries and 400 fewer bytes of WAL. |
| `run_attempts` | close of an attempt non-HOT, an entry in each of its 2 live indexes | HOT | `idx_run_attempts_open` had no reader (every reader reaches an open attempt through the unique key on run and attempt number) and its predicate named `outcome`. |
| `record_entries` | an entry in 7 indexes | 6 | `record_entries_project_kind_seq`: no query filters the Record by kind. |
| `project_rate_limits` | a take from a bucket non-HOT | HOT, page filled to 50 percent | `idx_project_rate_limits_updated_at_desc`: its one reader is the gauge sampler, which reads a table of one row per project every 15 seconds and now sorts them. |

The worker path drops two indexes of `worker_tasks`, which every task writes once and updates twice
(`idx_worker_tasks_assignment` is served by the primary key, `idx_worker_tasks_project_worker` by the
worker index, because a worker id is global). The pipeline path drops `idx_step_runs_pipeline_run_status`:
every status filter names the pipeline run, whose few step runs the unique key on `(pipeline_run_id,
step_ref)` finds, and without it finishing a step run is HOT. `idx_pipeline_step_runs_pipeline_step_id`
is kept although the load never scans it: it is the index behind the foreign key to `pipeline_steps`,
and deleting a step would scan every step run without it.

`index_state` is a stored generated column, so it cannot drift from `state`. An index on an expression
over `state` would not do: Postgres counts it as naming `state`, and the claim is then not HOT. A
query that finds runs by state filters on both columns, `index_state` for the index and `state` for
the truth, or names in a `// state-ok:` comment the other index that finds its runs.
[`internal/runstatelint`](../../internal/runstatelint/README.md) fails the test run for one that does
neither.

A pipeline run has values of its own (`pipeline_running`, `pipeline_paused` and so on), because no engine
claims it and it holds no slot. So a search by `index_state` for queued, live or finished runs never
finds one, and a pipeline statement names the `pipeline_` values, which small partial indexes serve.
An index of `runs` must not name a column that a claim writes, such as `started_at`, in its key or its
predicate: every claim would then write an entry in every index.

### What a check costs a run

Postgres reads and plans the expression of every `CHECK` and generated column again for each statement
that writes a row, whatever the statement changes. So `runs` has one check, `runs_rules_check`, which
calls `run_rules_hold`, and `index_state` comes from `run_index_state`. Both are plpgsql functions, which a
session plans once. Eleven plain checks with the same rules took a sixth of the database time of a run,
and one plain check that merged them was no cheaper. A new rule goes into `run_rules_hold`, in a migration
that replaces the function and adds the check again, because Postgres does not look at the rows that
exist when a function changes. Name its file `<number>_run_rules_<what>`: a test reads the last one.

A statement trigger fires for a statement that changed no row, so a trigger function on the path of a
run first looks for a row it cares for.

### Counting queued and running runs

No index tells a queued run from a running one, so a count of either by `state` would read every active
run from the table: a project's whole backlog on each trigger. The counts use the slots instead
(`internal/store/run_counts.go`):

- **Running** is the runs whose slot exists and whose state is `running`. Each slot's run is looked up by
  its primary key. A project's slots are found through its jobs, because the index of `run_slots` leads
  with the job, so the cost follows the project and not what other projects run.
- **Queued** is the active runs, counted in an index without reading the table, less the running ones.

Every move into `running` takes the slot in the same statement, and every move out of `running` frees it.
A move that names no claim, such as a cancel, a pause, a run timeout or the requeue of a lost worker's
run, can wait for the run's row lock while the run is requeued and claimed again. Its snapshot then shows
the slot of the first claim and not the slot and the attempt of the second, so it also calls
`release_late_claims`, which reads them again under the lock and frees what the statement itself did not.
A finish or a reaper move is refused once the run has another claim, so it needs no second look.

A count still checks the state of each slot's run and does not count slots alone, so that a slot left by a
fault takes a run off a limit at worst and never makes a count wrong. Both halves are read by one
statement, so a run claimed between them is not counted twice or missed.

### Worker and pipeline paths

The same harness runs a job answered by a gRPC worker (`WRITES_PATH=worker`) and a three-step linear
pipeline of job steps (`WRITES_PATH=pipeline`, one run is one pipeline run), at 50 and 15 starts per
second. Counts are per run, and per pipeline run for the third; the earlier value is first.

| Path | Transactions | Rows | WAL bytes | Index entries |
|---|---|---|---|---|
| Plain HTTP | 17.7 then 17.5 | 30.6 then 30.5 | 15.8 KiB then 15.1 KiB | 72.3 then 64.2 |
| Worker | 24.2 then 24.3 | 35.3 then 35.3 | 19.2 KiB then 17.8 KiB | 90.4 then 76.1 |
| Pipeline, 3 steps | 112 then 113 | 139 then 139 | 66.1 KiB then 63.0 KiB | 296.8 then 268.0 |

The worker path adds `worker_tasks` (1 insert and 2 non-HOT updates: the result is stored, then the task
is finished) and about 6 more transactions per run than the plain path for the task and its result.
The pipeline path adds per step a `pipeline_step_runs` row (1 insert and 3.6 updates: the start claim, the
move to running, the dependency count of a dependent, and the finish), three progression tables
(`pipeline_progression_events`, `_claims`, `_processed`: one insert each, and the claim deleted) and 7
outbox events in place of 3. The outbox and the Record dominate the WAL on every path, and the relay and
the chain allocation own them.

## The claim

`runs.ready_generation` rises each time a run is queued, and a PgQue ready event names the
generation it was sent for. A claim moves a `queued` run to `running` only if the generation
still matches, so a repeated or old event claims nothing, and concurrent claimers cannot both
win a run. No claim locks rows to skip them.

The claim holder carries that generation on its heartbeats and on every write that ends or
requeues the attempt. Leaving `running` for `queued`, `waiting`, or `paused` raises the
generation, so a run that is paused, waiting, or claimed again is out of reach of the earlier
holder: its writes match no row and change nothing. The reaper's write names the generation too, and also requires
that no heartbeat arrived since it judged the run stale.

A claim stores how long its lease is, not when it ends: the lease is over once the last heartbeat
is older than that. A heartbeat writes the attempt's heartbeat time and nothing else, and no index
covers that column, so Postgres can keep the new row version on the same page and write no index
entry (a HOT update). Attempt pages are filled to 45 percent, which leaves the room for it from
the first heartbeat on. A heartbeat also commits without waiting for its WAL to reach disk
(`synchronous_commit` off, local to its own transaction, never inside a caller's): a database crash
can lose the last beats, which is safe because the next beat refreshes the lease and the reaper
acts only on a beat older than the lease. The record that an HTTP call is going out commits the same
way, and losing it costs only that run's charge. Run state, the outbox, and the audit log always commit
synchronously. A slot has no lease: it is freed when its run leaves `running`, which for
a lost holder is the reaper's move.

A process that dies is replaced within about `STALE_THRESHOLD` (20 s) plus a quarter of it: the
holder beats every `HEARTBEAT_INTERVAL` (5 s), the lease is over once the last beat is older than
`STALE_THRESHOLD`, and the reaper's leader looks for such runs four times in each threshold
(`reaperScanTicks`), not once in each `REAPER_INTERVAL`, which keeps its 30 s for the other
passes. The retry delay follows, 1 s by default. DUR-006 measures it: first progress of a
surviving process 21 to 27 s after a SIGKILL, against a bar of 45 s. A holder that is stopped
for longer than the threshold loses its runs, and its late writes match no row. A lock a silent
network leaves behind is a separate, bounded wait: see `specs/leader-failover`.

Times that decide when a run is due, retried, or expired come from the database clock. A caller
that computes `time.Now().Add(delay)` hands the store a time on its own clock, and the store
writes `now() + delay` (`store/db_clock.go`), so a process whose clock is an hour slow retries and
expires runs on the same schedule as one that is on time (DUR-095). Two more decisions follow the
same rule:

- A run created with no state, or asked to be queued, is `scheduled` while its scheduled time is
  ahead of the database clock and `queued` when it is not. The insert decides
  (`runInsertState`) and `scanInsertedRun` reads the state back into `run.Status`; the queue
  sends the ready event by that state, not by a guess of its own. A caller that names another state
  keeps it.
- A snooze wakes the run at the time it asks for or at the run's expiry, whichever comes first.
  The expiry is a time the database stamped, so the move carries `next_retry_before_expiry` and
  the statement holds the wake time to `expires_at` itself.

A heartbeat costs one statement for all the runs a process holds each `HEARTBEAT_INTERVAL`, and
about 150 bytes of WAL per run (a lock record and a HOT update, no full page images). At 5 s that
is 28 KB/s of WAL for 1,000 running runs and 296 KB/s for 10,000, against 5 KB of WAL to create
and claim a run; at 10 s it is half of that. The statement takes 5 ms at 1,000 runs and 40 to
56 ms at 10,000. Of the 150 bytes, 56 are the ordered lock that keeps two batches that hold
several attempts from waiting on each other (`specs/lockorder`), so the batch cannot drop it.
`TestHeartbeatFlushCost` measures it (`docs/testing.md`).

The code behind an endpoint or a worker is a claim holder too. Its run token carries the attempt
and the generation, the API refuses a token the run has moved past with `409`, and the statement
that writes checks the generation again, so a reclaim between the two changes nothing. One case
keeps a released claim: a handler that puts its own run into `waiting` may still add logs,
checkpoints and state, because the run has no other holder until it is queued again.

## Parked runs

A run its job cannot take is parked: over `max_concurrency` or `max_concurrency_per_key`, or
the job is paused or disabled. The consumer that finds it so records it in `run_parked`, in a
transaction that follows the claim, and acks its ready event, so a backlog behind a limit is not
redelivered while it waits.

Whatever makes room sends the events again, in its own transaction (`queue_release_parked`,
migration `000025_parked_runs`): any statement that deletes a slot, and a job update that
resumes, enables, or raises or removes a limit. Releases go highest priority first, then oldest.
A released run takes up room until it is claimed, for at most 20 seconds, so one slot is not
filled twice. The claim still counts slots, so an extra release costs a re-park and never a run
over the limit.

The ready-run reconciler releases what that misses: a released run canceled before it was
claimed, more than 1,000 runs freed at once, and a run parked while its job was being changed.
`specs/returnbatch` models parking and releasing.

## Who makes each move

| Move | Made by |
|---|---|
| `scheduled` to `queued` | The delayed poller, when the run is due. The start window (`expires_at`) begins here. |
| `queued` to `running` | The queue claim. |
| `running` to `paused` or `dead_letter` | A `hold` or `block` [cost budget](#cost-budgets). |
| `running` to `completed` | The executor, or the SDK `complete` call. |
| `running` to `queued` | A retry, a restart, no worker free, a closed endpoint gate, or the reaper after a lost heartbeat or an expired lease. |
| `running` to `waiting` | The SDK `wait-for-event` call, `spawn` with `await_completion`, or a snooze. |
| `waiting` to `queued` | The event arriving, the last child run it awaits ending in any final state, a snoozed run reaching its wake time, or, for a run that never started, the job dependencies it is held on finishing. |
| `waiting` to `timed_out` | The timer leader, when the event does not arrive in time or the run timeout passes. A run that has already left the wait is not timed out by it. |
| `queued`, `running`, or `paused` to `timed_out` | The timer leader, or the executor whose call the run timeout cut short. |
| `running` to `paused`, `paused` to `queued` | The pause and resume calls. A budget hold ends as [below](#cost-budgets). |
| `queued` to `expired` | The reaper, for a run that did not start in its window. The table also allows it from `scheduled`, but the reaper never ends a run that was not queued yet. |
| any open state to `canceled` | A cancel call. |

A `paused` run is unfinished: it keeps its idempotency key, a cancel of its job's runs cancels
it, and its job cannot be deleted.

SDK `complete` and `fail` on a `waiting` run answer `409`: the run has to be running again first.

## Cost budgets

A claimed run is checked against its project, job and organization budgets before it is called
(`usage.Budgets.Admit`). A running run that reports its cost is checked again against its per-run
budgets (`ReportRunCost`). A `warn` budget never stops a run. A `block` budget ends it
`dead_letter` with `non_retryable`. A `hold` budget moves it to `paused` and records why in
`cost_holds`, in one transaction; the attempt is suspended and none is spent. When the check fails
and a budget that could stop the run applies, the run is not called: it is queued again after a
growing delay, spending no attempt.

A held run is queued again when a person approves it
(`POST /v1/cost-holds/{runID}/approve`), or when its budgets have room again: a limit raised, a
budget removed, or a new period. The server looks every 15 seconds in `engine` and `all` modes.
Budgets that block still apply at the next claim. The resume call also queues a held run, but
passes no budget, so the next claim can hold it again.

A held run keeps its attempt open, so it counts as started even when it was held before its first
call: the start deadline no longer ends it. While it is held, and after, only the run timeout
limits it.

## Endpoint gates

An endpoint's gate is its circuit breaker and its health score together. A run the gate refuses
goes back to `queued` on the same attempt, with the reason in its `error`, and is parked behind
the gate: `run_parked.gate` holds the project's key for the endpoint. It has no ready event, holds
no worker and no slot, and costs nothing while it waits, however long the outage, until its start deadline.

The ready-run reconciler releases it (`PgQueQueue.ReleaseGatedRuns`):

- While the circuit cools down, nothing.
- An unhealthy endpoint is owed one call per minute, and a circuit that has seen no success since
  it failed is owed one call. The reconciler releases the run that has made the fewest calls as
  that probe, and no second one while the first is unclaimed.
- Once a call succeeds, the gate is open and every run behind it is released, as far as the job's
  concurrency limits allow.
- A gate that no call has touched for five minutes is opened too: its runs no longer call that
  endpoint. Changing a job's `endpoint_url` releases its runs at once.

A probe is a real call: a probe that fails spends one of that run's attempts. A run that has not
started still expires at its start deadline, and the default one (the job's attempt timeout plus
60 seconds) is shorter than two probe cycles: the circuit cools for a minute, and a probe lost to a
crash is not repeated for another minute. A job whose runs must outlive an endpoint outage sets
`run_ttl_secs`, or its triggers `ttl_secs`. `specs/gatepark` models the gate and leaves start
deadlines out.

## Snooze

The executor snoozes a run when the call cannot be made yet for another reason: a full bulkhead,
or a setup error that may pass. The run moves to `waiting` with its wake time in `next_retry_at`,
which is what tells it apart from a run waiting on an event or a child. It holds no worker and no
concurrency slot, and its attempt number does not change. The delayed poller moves it to `queued`
at the wake time, so it passes the concurrency limits again. One snooze lasts at most 24 hours,
and a start deadline that falls first wakes the run so it can expire. A run snoozed for a setup
error more than `MAX_SNOOZE_COUNT` times ends `dead_letter` with `system_error`. Waiting for a
full bulkhead is not counted.

## Cancel

A cancel moves a run in any unfinished state to `canceled` at once, with its unfinished
descendants. Canceling a `canceled` run again returns it unchanged. A run in another final state,
and any other call the state does not allow (pause, resume, replay), answers `409` with the code
`invalid_run_state` and the `state` and `operation`. A bulk cancel reports a finished run as
`skipped`.

A run canceled after it was claimed is not sent: the executor reads the run right before an HTTP
call and its fallback, and the insert of a worker task refuses a canceled run. Each skipped call
counts on `strait_dispatch_canceled_before_send_total`. A cancel that commits after that look is
treated as one that arrived during the call.

A worker-mode call ends when the executor's next heartbeat finds its run canceled: the worker
gets a `CancelTask` with the reason `run canceled`, within `HEARTBEAT_INTERVAL`. A call to an HTTP
endpoint is not interrupted; its answer is recorded as a late result.

## Timeouts

| Timeout | Set by | Counts | When it passes |
|---|---|---|---|
| Attempt timeout | The job's `timeout_secs`, or the endpoint override; a trigger's `timeout_secs` (up to 86400 and no longer than the run timeout) or a pipeline step with its own timeout replaces it, stored as `runs.timeout_secs_override`. With `ADAPTIVE_TIMEOUT_ENABLED`, an HTTP call gets 1.5 times the job's recent p95 when that is longer, unless the trigger set the timeout. | One call to customer code. The fallback call gets its own. | The attempt fails with `job_error` and is retried while attempts are left; the last one ends the run `dead_letter`. |
| Run timeout | The job's `run_timeout_secs`, or the trigger's. Zero means none; the most is 30 days. | The whole run, retries and waits included, from the time it is due. Stored as `runs.deadline_at`; a reschedule moves it. | The run ends `timed_out`, with no further attempt. |
| Start deadline | The trigger's `ttl_secs` (`runs.expires_at`); a trigger without one gets the job's attempt timeout plus 60 seconds. | The wait for the first start only, from the moment the run is queued. | The run ends `expired`. |

A run has started once a claim of it got as far as a call. A run handed back to the queue before
any call (a snooze, or no worker free) has not, and its attempt row ends `canceled`. A retry, a
resume, or a wake of a started run is limited by the run timeout alone.

The claim passes over a run past either deadline, so one that the timer leader or the reaper has
not reached yet starts no call. The executor bounds each call by what is left of the run timeout, and a worker
task's `timeout_secs` is the time that leaves: whole seconds, rounded up. The end of that time leaves with
the call, as `Strait-Deadline` or the `deadline` of an assignment, on the clock of the database. Every
claim reads that clock (`JobRun.Clock`), so an executor whose clock is off judges a deadline as
the database does. The executor looks again right before the call, and a run past its deadline then ends
`timed_out` with nothing sent. The reads one run makes for itself (its variables and checkpoint) end at
the deadline too. A read that other runs share does not, because the deadline of one run must not fail it for
the others.

A spawned child gets the earlier of its own deadline and its parent's, in the statement that creates it
(`runInsertChildDeadline`), and a reschedule keeps it there. A continuation has only its own.

A run that ends `timed_out` cancels its unfinished descendants, and cannot spawn another child: `spawn` answers
`400`. A job chained on the failure is not a descendant.

An answer that arrives for a `canceled` or `timed_out` run changes nothing. It is kept in
`run_attempts.late_result`, and the timeline gets a `late_result` event. This includes a worker
that answers after the server ended its call.

## Failure reasons

A run in `failed` or `dead_letter` has a `failure_reason`; a run in any other state has none.
The database enforces both, and `code_changed` is allowed on `dead_letter` only.

| Reason | Recorded when | Retried |
|---|---|---|
| `job_error` | The target answered `408`, `425`, `429`, or a `5xx`; the call ran out of time; the result was unusable; a worker or the SDK reported a failure. | Yes |
| `unreachable` | The target could not be reached, or no worker was available. | Yes |
| `crash` | The attempt's heartbeat was lost, or a worker reported the task abandoned. | Yes |
| `system_error` | Strait could not run the attempt. | See below |
| `non_retryable` | The customer's code declared an error that is not retried, the target answered with a `3xx` or another `4xx`, the outbound address guard refused it, or a `block` cost budget stopped it. | Never |
| `code_changed` | The code a waiting run would resume no longer matches. No path records it today. | Never |

`failure_reason` is also the label on `strait_dispatch_attempts_total`, a filter on
`GET /v1/runs`, and a field of the on-failure trigger payload.

## How a failed attempt ends

A run carries its own attempt budget, `max_attempts`, set when it is created: the value of a
job-step's retry policy, the `max_attempts` of the trigger, or the job's. Editing the job does not
change it.

`RetryPolicy.Next` in `internal/domain` decides. It is a pure function: the caller gives it the attempt,
the reason, the clock of the database and a random number. The executor and the reaper both use it, and the write
that ends the attempt carries its answer.

1. An attempt that fails with a reason that allows a retry, with attempts left, goes back to
   `queued` with its next attempt number and a retry time. The run records no failure reason yet. A retry due
   outside the policy's `window_cron` gets the time the window opens. `runs.retrying_since` keeps
   the start of the first attempt that failed; when the next attempt would start more than
   `give_up_after_secs` after it, there is none.
2. An attempt that fails with a declared error (`domain.DeclaredError`) follows what the error says, not the status
   of the answer. One that is not retried ends the run `failed` with `non_retryable`, and is
   no dead letter. `runs.declared_error` holds the error next to its text, and the next write of `error`
   without one clears it.
3. Otherwise the run ends `dead_letter` with the reason. This includes a last attempt that timed
   out, a lost heartbeat on the last attempt (`crash`), and a job whose poison pill threshold
   is reached.
4. A platform failure (`system_error`) ends the run `dead_letter` without spending another
   attempt: a missing job, a permanent dispatch setup error, or too many snoozes
   (`MAX_SNOOZE_COUNT`). A setup error that may pass is snoozed instead.
5. The SDK `fail` call, and a worker result handled with no executor attached, end the run
   `failed` with `job_error`.

A lost worker's run is usually requeued in SQL (`requeueLostWorkerRunsSQL`), which cannot judge a window or a time
limit. A run whose policy has one waits for the reaper.

### Dead-letter cap

The executor, the reaper, the gRPC worker plane, and a cost budget that stops a running run apply
the cap when they dead-letter it ([`internal/deadletter`](../../internal/deadletter/README.md)).
The cap counts the dead letters still in the queue, which is also what the job's
`dlq_alert_threshold` counts. Under `drop_oldest` the job's oldest dead letter is hidden to
make room. Under `reject` the run ends `failed` with the same reason, and its error starts with
`dlq overflow`. A cap check that errors lets the run be dead-lettered.

Under `drop_oldest` the executor, the reaper and the gRPC worker plane make the room in the
transaction of the move (`RunMove.DeadLetterLimits`, `store/dlq_trim.go`), so stopping the
process cannot leave the queue over a cap. The movers of one project trim one after another, so
two of them cannot each count the queue without the other's letters. A job gives up at most one letter for each it brought and
never its only one, so a job's first dead letter can still pass a full project cap. The reaper
decides `reject` for a whole pass before its move. A cost budget stop carries the limits in its
own transaction (`UpdateRunStatusTrimmed`) and hides its overflow there, like the other movers.
`specs/deadletter-trim` is the model.

Under `reject` a full cap also refuses new triggers of the job with 409 and `reason=dead_letter_full`
(`runs.Triggerer`). A repeated idempotency key still answers with its run, and a schedule, debounce
or batch run whose trigger was already accepted is still created.

## Idempotency keys

A trigger that carries an idempotency key creates at most one run. `trigger_keys` holds one row
per project, environment, job, and key, pointing at that run. The row is claimed by the
transaction that inserts the run (`store.ClaimTriggerKey`, or `store.ClaimJobKeys` for the keys of a batch), so a trigger that fails or is killed
leaves no key behind, and a concurrent trigger with the same key waits for the first one to end.

A repeat of the key answers with the existing run, whatever state it is in, including
`dead_letter` and `canceled`, and ignores the new body. The key answers for 24 hours from the
trigger that created the run, and past that for as long as the run has not finished. After that
the key starts a new run. `DELETE /v1/runs/{runID}/idempotency-key` frees it early. A replay is a
new run and takes no key.

Strait derives keys for its own triggers: `schedule:<schedule_id>:<scheduled_time>` for a
schedule fire, `event:<event_id>:<subscription_id>` for an event, `debounce:<pending_id>` and
`batch:...` for buffered triggers. The model of the claim is in `specs/triggers`.

## Job chaining

A job can name a job or a pipeline to start when its run completes, or when it ends `failed`,
`timed_out` or `dead_letter`. The executor chains the runs it ends itself
(`worker.OnCompleteTrigger`). Runs ended by the API (a report through the SDK) or by the scheduler
chain through `worker.ChainingCallback`, which wraps the step callback of those two. The executor
must not be given the wrapped callback.

Both create what they chain through `runs.Chain`: the job check, the quotas, the rate limit, the
daily cost budget, the dead-letter cap and the version pin of a trigger, under the key
`chain:<run_id>` for each target. The lineage depth limit of the project is checked before either
target. A chained pipeline run carries its depth in the tag `strait_lineage_depth`, which a step's
run is measured by, so a loop through pipelines ends too.

A run's end is committed first and the chain starts after it, so the move that ends a run also
writes the chain down. When the run ends in `completed` with a success target, or in `failed`,
`timed_out` or `dead_letter` with a failure target, the same statement inserts a row in `run_chains`
(`runChainEffect`, `internal/store/run_chains.go`). The process that ended the run starts the chain
at once and deletes the row (`OnCompleteTrigger.finish`). A process that dies in between leaves the
row, and `scheduler.ChainRelay` starts the chain of every row older than its grace through
`ChainingCallback.ChainRun`, under the leader lock of the `chain_relay` loop. The key
`chain:<run_id>` makes a second start of the same end start nothing, so the inline start and the
relay cannot both create a run: a chained job claims the key in the transaction that inserts the
run, and a chained pipeline run is refused by a unique index on its source run
(`idx_runs_pipeline_chain_source`) when a start that stalled past the relay's grace meets the
relay's start. A start the engine refuses for good (a limit, a missing target, a
project that does not accept runs) deletes the row without a chained run. Any other failure retries
with a backoff and, after ten attempts, leaves the row with `failed_at` set. Retention and the
project purge delete the rows with the run. Model: `specs/job-chain`.

## Debounce and batch

A job with a debounce window does not create a run when it is triggered. The trigger is written to
one pending row per `(job, debounce_key)`, replacing the payload of the previous one and pushing
`fire_at` out by the window. An empty `debounce_key` is a slot like any other, so every trigger of
the job without a key shares it. The debounce poller locks a due row, creates the run and deletes
the row in one transaction; a trigger that arrives meanwhile waits and then starts a new row.

A job with batching buffers each trigger. The batch flusher deletes the buffered items and creates
one run holding them in one transaction.

## Pipeline steps

`internal/pipelines` maps the end of a job run onto its step: `completed` completes the step and
keeps the result, `canceled` cancels it, and `failed`, `dead_letter`, `timed_out`, and
`expired` fail it with the run's error.

## Changing it

A new state, move, or reason changes `internal/domain`, the function `run_rules_hold`
(see [What a check costs a run](#what-a-check-costs-a-run)), the state names written in the triggers and functions of
`migrations/000004_runs.up.sql` and `000003_jobs.up.sql`, the statements in `internal/store` and `internal/queue` that name
states, the model in `specs/runs`, and this file.
`internal/store/run_kind_checks_integration_test.go` tries the values of the domain against the table.
