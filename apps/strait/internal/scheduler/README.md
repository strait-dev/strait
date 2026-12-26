# scheduler

The background loops of the `engine` and `all` modes: the schedule leader that fires cron
schedules, the reaper that recovers runs a dead executor left behind, the ready-run reconciler that repairs lost ready
events, the debounce, batch and dependency sweeps, the retention deletes, and the upkeep of indexes and partitions.
`cmd/strait` builds it with `scheduler.New`, adds the other jobs, and starts it; the loops call the store, the queue, and
the pipeline engine's callbacks. It executes nothing itself: a run it creates or recovers is claimed
and dispatched by `internal/worker`.

## Interface

- `New(ctx, cfg, store, queue, wfCallback, wfTrigger, opts...) *Scheduler` and `Scheduler.Start`
  and `Stop`. Every loop is a `schedulerComponent` in `components.go`; `trackComponents` runs each in
  a task of one `tick.Scope`, with panic capture, restarts, and a bounded shutdown
  (`SCHEDULER_COMPONENT_SHUTDOWN_TIMEOUT`). A component that panicked and started again is still
  running for `Stop`, which names it when it is not done at the deadline.
  `Stop` cancels the components and returns at the deadline, also while one of them ignores that.
- `Job`: one periodic pass, with its name, interval, advisory lock and pass. `Job.Run` ticks,
  checks in with Sentry and logs a failed pass; `Job.RunOnce` makes one pass. A job with a `Next`
  passes sooner than its interval when that names work due earlier. A component gives its
  `Job()`, `Retention.Jobs` gives one per delete, and `CanaryJob` wraps the canary evaluator.
- Options: `WithJobs` adds jobs; a job with no pass does not start. `New` builds the jobs every
  engine runs (the reaper's three, index maintainer, debounce, batch, stats) and `cmd/strait` adds the
  rest. `WithTimers` (the timer leader of `internal/pipelines`) and `WithSLOEvaluator` have loops of
  their own, as the schedule leader and `DelayedPoller` do, because they also wake between ticks.
- `WithDueRunLeader(sessionURL)` lets `DelayedPoller` lead. Without it, it releases only runs that
  are overdue by an interval.
- `WithTimerPath` moves the schedule leader and `DelayedPoller` to a store and a queue on the timer pool,
  so a full background pool makes nothing that is due at a time late.
  Its `WorkflowTrigger` starts the workflow runs of schedules. Without one their times are put off, and the
  latest of each is started once it is set.
- `AdvisoryLocker` and `AdvisoryLockRunner`: how a loop becomes a singleton. The store implements
  both; a nil locker runs the loop unlocked, which only tests do.
- `Singletons()` (`singletons.go`): the registry of every loop that runs on one process at a time, also
  the outbox relay and the timer leader, whose code is in `events` and `pipelines`. Each entry has the
  name, lock id, owner module, the component of `cmd/strait` that starts it, its modes, and its bound:
  the longest it goes without a holder after the holder's process is killed.
  `Singleton.FailsOverInTarget` tells the loops that another process leads within `FailoverTarget` (45 s)
  from those whose work waits for the next pass.
- `Reaper.ReapOnce` and `CronScheduler.FireDue` run one pass for integration tests.
- Narrow store interfaces per loop (`CronStore`, `ReaperStore`, `RetentionStore`, ...): each loop
  declares only what it reads and writes, and `SchedulerStore` is the union for the loops `New` builds.

## Hides

Which loops share a lock, how batches are sized, how the reaper splits its interval into scan
ticks, and the order of the passes in each reaper job.

## Seams

- `AdvisoryLocker` and `AdvisoryLockRunner`: a real seam. The adapter is `store.Queries`; tests pass
  fakes that grant or refuse the lock.
- The per-loop store interfaces: the adapter in production is `store.Queries`; unit tests use
  fakes, integration tests the real store.
- `PipelineCallback` and `PipelineTrigger`: implemented by `internal/pipelines`, so the scheduler
  does not import the engine.
- `WorkflowTrigger`: filled by an adapter over the trigger of `internal/workflows`, which also calls `WorkflowFire.Admit`
  in its transaction. `serviceWorkflowTrigger` in `schedules_integration_test.go` is one.
- `ProjectPurger`, `ConnectionPurger`, `ProjectDeleteNotifier`, `RecordRetention`: retention's
  seams, wired in `cmd/strait`.

## Edges

Imports `config`, `crashpoint`, `crypto`, `deadletter`, `domain`, `fanout`, `httputil`,
`insights`, `queue`, `runs`, `store`, `telemetry` and `usage`. Only `cmd/strait`
imports it, and the crash tests in `internal/crash`, which read the registry of singletons. Run creation
goes through `internal/runs`, never through the store directly.

## Data

Owns no table. It writes through the store: `runs` and their attempts, `schedules`, the debounce and
batch buffers, the pending chain rows, parked and gated runs, audit dead letters, API key rotation, and
the retention deletes. The housekeeping of the reaper also empties the history of the enqueue outbox,
which nothing writes anymore. It reads `jobs` and the pipeline tables to decide moves.

## How it works

1. **Singleton loops.** Every loop below that must run on one node takes a session advisory lock
   through `runWithOptionalAdvisoryLock`, except the timer leader, the due-run leader and the outbox
   relay, which hold theirs on a session of their own. The lock is held on a connection the store pings; a
   holder whose session dies silently stops within a bound and a standby takes over
   ([specs/leader-failover](../../specs/leader-failover/README.md)). Lock ids are constants of
   `singletons.go`, and a new loop adds its entry to `Singletons` there. A job whose
   pass can run for minutes sets `Job.Long`: such passes share half of the lock sessions that the
   schedule leader and the queue ticker leave. A loop that leads for as long as it lives runs under
   `RunAsLeader` and keeps its session all that time, so a new one raises `config.DBResidentLockSessions`.
2. **Schedule leader** (`cron_leader.go`, `cron_batch.go`). The holder of `cronLeaderLockID` takes
   due rows of `schedules` in batches. One transaction per batch moves each schedule to its next
   time, claims each fire's idempotency key, admits against the project run quota, and writes the
   job runs. `CRON_FIRE_WORKERS` workers each own a shard of projects so two never contend for one
   project's admission lock ([specs/cron-shards](../../specs/cron-shards/README.md),
   [specs/schedules](../../specs/schedules/README.md)). Pipeline and workflow schedules start their runs after the
   batch commits (`cron_start.go`): a claim with a 2 minute lease, the start, the claim kept, and then the move of the
   schedule. The transaction that creates such a run stops when the schedule changed since it was read
   ([specs/schedule-edits](../../specs/schedule-edits/README.md)). The starts and the fire transactions of all workers share `CRON_FIRE_WORKERS` slots, so
   cron never holds more background connections than that. A leader holds the lock for one 30 s term
   and asks again. The fire key is `schedule:<schedule_id>:<time>`, so schedules of one target fire beside each other. A
   decided time leaves its run, or the reason it was refused, on the schedule (`store.ScheduleOutcome`).
3. **Reaper** (`reaper.go`). Four jobs (`Reaper.Jobs`), each on one node at a time. `reaper`
   recovers runs: stale runs (heartbeat lost) are requeued with backoff or ended with failure reason
   `crash` once their attempts are spent, using batched run moves; expired runs end; stuck webhook
   deliveries are reset. No step of it waits for an endpoint of a customer. Stale detection runs on shorter scan ticks than
   the rest so a lost run is found within a quarter of the stale threshold. `pipeline_repair`
   handles stalled pipelines, orphaned step runs and received events a step
   missed; orphaned step job runs and waiting step reopens are read in one batch per
   pass, with single reads as the fallback when a batch read fails.
   `reaper_housekeeping` deletes what is past its window (with the circuits of endpoints that no call changed for
   30 days), replays the audit dead letter and reports job queue depth. `api_key_rotation` (`api_key_rotation.go`) rotates the API keys that are
   due. `ClaimAPIKeysDueRotation` takes them in batches in which projects take turns, and puts the next
   try of each key off, from 5 minutes to 6 hours, so keys that cannot rotate hold up no other. A pass
   claims for one minute at most. The mark of the old key and its audit event are one transaction, and a
   rotation that ended early is made again, which revokes the key it left (`specs/auditedchange`). The
   claim takes nothing while a process holds the `reaper` lock, because the release before this one
   rotates under it; it can go once no such release runs.
4. **Ready-run reconciler** (`ready_run_reconciler.go`). Every 10 s it re-emits ready events for
   `queued` runs that lost theirs, releases parked runs that have room and runs behind endpoint
   gates that opened. It is the repair for a crash between a run's row and its event.
   It takes no lock and runs on every engine, as the canary evaluator and the backpressure sampler do.
5. **Sweeps.** `DependencyRelease` queues runs held on job dependencies, `DebouncePoller` and `BatchFlusher` fire
   buffered triggers, `DelayedPoller` releases scheduled runs, retries and
   snoozes whose time came, and `PriorityPromoter` raises the priority of old queued runs so they
   are not starved. `BigValueSweep` deletes the objects of large values that nothing refers to any more, with
   the metrics and the alerts of a backlog; it runs only with object storage.
6. **Retention** (`retention.go`). Ten jobs, each under its own lock and in short transactions
   that take one project at a time, and an eleventh that trims the Record when `internal/record` gives
   one: finished runs past each project's retention, capped by the
   deployment's limit, and inbound events (both waiting for the analytics export when it lags), webhook and
   notification deliveries that ended, 30 days after they were made, idempotency keys, ready-event rows, engine tables,
   idle endpoint health scores, the finished-run totals (`run_stats`) no window reads any more, project
   purges, deployments that no environment uses and no rollback goes to, revoked connections, stale buffers and the
   project delete alert.
7. **Upkeep and alerts.** `SLOEvaluator` writes a low budget as an event with its evaluation, and `AnomalyMonitor`
   tells of cost spikes and writes an event for a job out of its range; the index maintainer keeps the indexes healthy, `PartitionEnsurer` creates the next monthly
   partitions of the enqueue outbox history and, with `WithWorkflowJournal`, the day partitions of the workflow
   journal a week ahead, dropping empty days older than 45 days, and `PartitionReclaimer` drops old ones when
   `PARTITION_RECLAIM_ENABLED` is set, `PlanDriftMonitor` watches the plans of the hot queries, and
   `DLQAgeOut` masks old dead letters so they stop counting toward the caps. Each has one holder. So does
   `late_worker_results`, which `cmd/strait` builds: it applies the worker results whose engine died.

## Invariants and gotchas

- A scheduled run begins a trace of its own (`withNewRunTrace`), linked to the pass. A run for triggers that
  waited continues a trace (`withTriggerTrace`): that of the last trigger of the debounce key, or of the newest
  trigger of the batch, with links to the others.
- The store remembers when this process last saw a holder of each lock it asks for
  (`store.LeaderLockSight`), and `singleton_metrics.go` reports it by the `singleton` label:
  `strait_scheduler_singleton_gap_seconds`, `strait_scheduler_singleton_bound_seconds` and
  `strait_scheduler_singleton_holder_changes_total`. One process sees its own asks only, so the gap
  of the fleet is the smallest of its processes:
  `min by (singleton) (strait_scheduler_singleton_gap_seconds)`. It is too long above the bound plus the
  20 s lease of a silent session.
- A loop that passes less often than `FailoverTarget` does not fail over sooner than its next pass on
  another process. A pass its holder did not finish waits until then.
- A loop that does work outside its lock is a bug: every pass runs inside the `fn` handed to the
  lock runner, on the context it provides, which is canceled when the session is lost. Take no new
  session lock outside `RunWithAdvisoryLock`; a test fails for it.
- A fan-out of one pass goes through `fanOut` (`fan_out.go`): every item is tried, also after a cancel or a
  panic of another item, and the panic is raised again at the end, so it still counts against the restarts of
  the component.
- The reaper only moves a run it saw stale, fenced on the claim generation it read. A run that
  moved on first answers `ErrRunConflict` and is skipped, not an error.
- `DelayedPoller` has one leader (`store.LeadDueRuns`, a session with its own lock). It releases due
  runs a batch at a time, sleeps until the next due time, and is woken when a commit makes a run due
  within two seconds (`wake.DueRuns`). It also looks once per `POLLER_INTERVAL`, at most a second
  apart, because a wake can be lost. The other processes ask to lead once a second and release only
  what is overdue by an interval, so a frozen leader delays a run by about that. No run depends on
  the lock: a release checks the state on the row it locked
  ([specs/activation](../../specs/activation/README.md)).
- The start window of a scheduled run (`expires_at`) begins when the run is queued. A scheduled run
  never expires, however late its release is; the reaper expires queued runs only.
- `DebouncePoller` fires due triggers a page at a time, projects in turn and oldest first, up to 16
  pages a pass. It fires two projects at once, each on one pool connection beside the one that holds
  the advisory lock. A refusal puts the refused trigger off by 5 minutes and leaves the ones behind it
  (the project's, or the job's when its own rate limit refused) due for the next pass.
- `BatchFlusher` reads due batches a page at a time, projects in turn and oldest first, up to 16
  pages a pass. A batch that cannot flush (its project or job is over a limit, or its write failed) is
  put off until the next pass, so it never takes another batch's place in a page. The batches of a
  disabled or paused job are not listed; they wait for the job or the 24 hour sweep.
- A debounced or batched trigger is admitted when it fires, in `fire_limits.go`: one transaction takes
  the project's admission lock, reads the job, and counts the queued, executing and daily cost quotas
  and the job's rate limit before it writes the run ([specs/batch-flush](../../specs/batch-flush/README.md)).
- A stale run is retried by the job's `RetryPolicy`, as an executor would. A policy with a window or a time limit is judged
  on the database clock, and its runs wait for the next pass when that cannot be read.
- A job that cannot be read leaves its stale runs for the next pass: ending them could end a run
  with attempts left.
- A target that is turned off refuses each time of its schedules. The schedule shows the reason
  (`last_refused_reason`) and no `trigger.rejected` is published, because nothing was asked to run.
- An overlap policy belongs to the schedule and looks at every open run of the target, whatever started it. Two
  schedules of one job with `cancel_running` that fire in one batch keep both runs.
- A transaction that fires or edits takes its locks in one order: admission, project settings, target, schedules by id
  ([specs/schedule-locks](../../specs/schedule-locks/README.md)). A batch therefore reads which schedules are due without
  a lock, takes the admission locks of their projects, and locks the rows after, with the check that each is still due.
- A trigger dropped for good publishes `trigger.rejected` in the transaction that decides it: a
  scheduled time with its claim, a debounce with the delete of its row. A trigger that is deferred
  or rescheduled publishes nothing.
- The reconciler interval plus `queue.ReadyEmitStaleAfter` must fit inside the shortest start
  deadline (61 s), or a run lost to a crash expires instead of being repaired.
- Every window that deletes (the retention jobs, the reaper's retention passes, the partition
  reclaimer) is counted from `DatabaseTime`, never the process clock, and a pass that cannot read it
  deletes nothing. A cron run's execution window is judged at the database time its schedule was
  taken at.
- Retention calls that touch a project take a `store.ProjectScope`; the cross-project listing takes
  a `store.SystemScope` with a name. Do not widen a delete beyond one project's scope.
- Retention of runs and of inbound events waits while the ClickHouse export lags more than six hours
  (`waitsForExport`), because the export reads parts of a run from its row. A new delete of something the
  export reads needs the same gate, and the time the gate read as its cutoff (`specs/retention`).
- Telemetry and Sentry check-ins on each component are load-bearing for on-call: keep them when
  you add a loop.

## Testing

- Unit tests with fake stores for every loop. Integration tests (`-tags integration`) run the real
  store and Postgres: `reaper_integration_test.go`, `cron_*_integration_test.go`,
  `retention_integration_test.go`, `leader_liveness_integration_test.go`.
- Crash tests in `internal/crash` kill the process at `SchedulerAfterScheduleAdvance`,
  `SchedulerBeforeFireCommit`, `SchedulerBeforeStaleMoves` and `SchedulerAfterStaleMoves`
  (`schedules_crash_test.go`, `run_batch_test.go`, `kill_matrix_jobs_test.go`).
- Specs: `schedules`, `schedule-edits`, `schedule-locks`, `cron-shards`, `leader-failover`, `lock-sessions`, `activation`, `depwait`,
  `dependency-release`, `debounce`, `retention`, `purge`, `delete-alert`, `admission`, and the reaper steps
  in `runs`, `claim` and `lockorder`.
- Scenario prefixes: `TRIG` for schedules and triggers, `RUNS` and `DUR` for recovery.

## Changing it

How a singleton fails over, and which mode runs what, is in
[services](../../docs/architecture/services.md).

A new periodic pass: a store interface of its own, a `Job` added in `cmd/strait`, a lock id and an
entry in `Singletons`, a metric and a log line for each pass, a spec if two nodes could both run it,
and an integration test. A change to a move the reaper makes also changes
[run lifecycle](../../docs/architecture/run-lifecycle.md), the `runs` spec, and the crash tests
that cover it. A new `SCHEDULER_*` setting goes in `internal/config`, `.env.example`, and the
environment variable page of `apps/docs`.
