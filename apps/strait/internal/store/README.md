# store

All access to PostgreSQL: raw `pgx/v5` statements, one file per table area, behind the `Queries` type. It
owns the scopes that say whose rows a statement may touch, the pools and how they are split, the run state
moves (single and batched), the usage and budget shard rows, the leader lock sessions, the migration runner
and the background sweeps. Every other module reads and writes its tables through it. There is no ORM; SQL
lives next to the Go that calls it.

## Interface

- **`Queries`** (`store.New(db)`): the methods. `DBTX` is the connection it runs on (a pool, a transaction, or
  a `ScopedPool`). `RunInTx(ctx, fn)` runs `fn` in one transaction, again after SQLSTATE 40001 or 40P01
  (so `fn` must have no effect outside the database), and in a savepoint when a transaction is already open.
  `WithTxQueries`, `WithTxOptions` and `TxScopedTo` cover callers that begin their own.
- **The end of a transaction** (`tx_end.go`): `AfterCommit(ctx, fn)` runs `fn` once the transaction on `ctx`
  has committed and returned its connection, and drops it with a rollback of the transaction or of the
  savepoint it was added in. `RunInTx`, `WithTx` and `WithSavepoint` report their end; a caller that begins its
  own transaction binds it with `ContextWithTxEnd` and reports the commit, or with `ContextWithTx`, and then
  `fn` never runs. `RememberInTx` and `RecallInTx` keep a value for the rest of the same transaction.
  `HoldsConnection(ctx)` says whether the context has a transaction that is still open, and so has a connection or
  takes one with its next statement.
- **`BeginRequestTx`** (`request_tx.go`): the transaction of an API request. It sends nothing and holds
  no connection until its first statement: `BeginRequestTxWith` bounds that wait and asks for a place first, and
  `RequestTxRefusal` says that a transaction got no connection and so stored nothing. `CommitWith` makes one
  statement the whole transaction, which commits in the round trip that carries it; whoever began the transaction
  asks `RequestTxCommitted` whether that happened before it commits or rolls back. The `BEGIN`, the project for row level security, savepoints and their release, and any statement
  given to `Defer` wait and go out in one round trip with the next statement that has an answer, or with the
  commit. `Defer` is for a statement whose caller only needs it to have succeeded. Its error comes from the
  statement it travelled with or from the commit, so nothing commits behind a failed one. On any other
  database `Defer` runs the statement at once.
- **`WithDeferringTx`** (`request_tx.go`): the same kind of transaction for the passes of the event relay. `KeepWrites` keeps
  back writes whose answer nobody reads, and `FlushKept` sends them and returns the first error, which does not say
  whose it is.
- **Scopes** (`scope.go`), built by the code that authenticated the caller and immutable afterwards:
  `ProjectScope` (every environment of one project), `Scope` (one environment), both a `TenantScope`;
  `OrgScope` (the live projects of an organization, resolved after the caller's access is checked); and
  `SystemScope` (the whole database, named for the background job that holds it). A zero or malformed scope
  is refused before a statement is sent (`ErrMissingScope`), a row of another tenant is `ErrScopeMismatch`,
  and an environment-bound scope on a project-wide table is `ErrEnvironmentNotAllowed`
  (`ProjectOnly` narrows). Methods that take a scope are the `...Scoped` forms; a method that reads or
  writes by a bare id is on a list (below) with the reason.
- **Context scopes** (`platform.go`): `ProjectScopedContext(ctx, id)` and `PlatformContext(ctx, reason)` name
  the row level security scope of what runs under `ctx`; `PlatformReason` is a closed list (`executor`,
  `scheduler`, `pipeline`, `relay`, `delivery`, `audit`, `worker_stream`, `monitoring`, `credential`,
  `operator`, `organization`). `ScopedPool` applies them to a pool. `ContextWithReadScope` and `ReadScope`
  serve a request that only reads, one statement at a time. `ContextAcrossProjects` widens one read after
  access was checked. [Data and tenancy](../../docs/architecture/data-and-tenancy.md) is the full account.
- **Run moves** (`run_moves.go`, `run_move_batch.go`): `UpdateRunStatus(ctx, id, from, to, fields)` (a repeat
  succeeds, a move from a state the run left is `ErrRunConflict`), `UpdateRunStatusForActiveRun` (also fenced
  on the attempt), and `MoveRuns(ctx, []RunMove)`, which applies a batch as one statement and answers each
  move alone. `WithRunClaim` puts the claim generation a mover holds on the context; `HoldRunClaim` keeps a
  run's claim for a transaction. A move is checked against `domain.TransitionRun`.
- **Runs of every kind** (`runs_any_kind.go`): `ListRunsOfAnyKind(ctx, scope, RunFilter)`, `GetRunOfAnyKind(ctx, scope, id,
  reaches)` and `GetRunKinds(ctx, scope, ids)` return `domain.Run`, what a caller is shown of a job, pipeline or
  workflow run. They leave out hidden dead letters and the runs of another environment. `reaches` decides for a key of
  one environment about a pipeline run that is pinned to none; with no `reaches` the answer is `ErrRunNotFound`.
- **Events and waits read back** (`events_read.go`, `event_triggers.go`): `ListStoredEvents` (by source, key and time) and `GetStoredEvent` say what
  came in and what it did: the outcome for each target and the waits it ended. `ListRunWaits` and `GetRunWait`
  (`run_waits_read.go`) have the waits of runs of every kind: of a workflow run those for an event, whose payload stays
  with the event. `ListEventTriggersByProjectScoped` has no waits of workflow runs. A scope of one environment sees the events sent from it and those for every environment, and no
  run of another one.
- **Filtered lists**: `ListDeadLetters(ctx, scope, DeadLetterFilter)` takes a target, kinds, failure reasons and the time of
  creation, `ListWebhookDeliveriesFiltered` takes a status and a subscription, and `RunFilter` also takes a schedule.
- **Review of webhook URLs** (`webhook_url_review.go`): the id of a review is a UUID of version 8 made from the project and
  the URL. No row holds it, and `ApproveWebhookURL` finds the URL by it only among the waiting deliveries of the project.
- **Endpoint sync** (`workflow_sync.go`): `GetEnvironmentBySlug` reads every environment of a project, so a caller bound
  to one environment can tell another one from none. `ReadWorkflowEndpointSecret` opens the current secret of the
  workflow endpoint at an address, for the describe call. `KeepWorkflowEndpoint` creates the endpoint of an address or
  rotates its secret, with the rule of a registration (a rotation needs `mayChangeTargets`). `ListMissingWorkflows`
  lists the workflows of an environment, not archived, whose slugs a description lacks. Each joins an open
  transaction.
- **Limits of workflow runs** (`project_settings.go`, `workflow_branches.go`): `WorkflowRunLimits` reads the steps, branches
  and cleanup time a project set, and `CountWorkflowBranches` counts the branches a run has in each group. The cleanup
  time is used by the trigger `workflow_run_cleanup`, which creates the cleanup run.
- **Worker lists in pages** (`workers.go`): `ListWorkersPage` and `ListWorkerTasksPage` page by keyset. `ListWorkersScoped` and
  `ListWorkerTasksByWorkerScoped` still page by offset, which repeats and skips rows while others are added.
- **Locks:** `RunWithAdvisoryLock(ctx, id, fn)` runs a leader pass on a pinned session with a lease and a
  ping (`LockSessionLiveness`); `EnterLeaderPass` refuses a nested leader lock (`ErrNestedLeaderLock`).
  `LeadTimers`, `LeadDueRuns` and `DialOutboxListener` open the timer, due-run and outbox sessions.
  `LeaderLockSight(id)` says when this process last saw a holder of a lock it asks for; every one of these sessions reports to it.
- **Pools** (`pool_split.go`): `PlanPools(cfg)` returns the pools a process opens and which path each serves
  (`PoolAPI`, `PoolDispatch`, `PoolBackground`, `PoolAnalytics`, `PoolLocks`, or one `PoolShared`).
- **Migrations:** `RunMigrations`, `CheckMigrationState`, `MigrationFiles` over the embedded `migrations/`.

## Hides

The SQL text, column lists and scan order, how a scope is bound to a statement, how a batch is encoded, how a
session lock is kept alive, and the cost shard layout. Callers see typed errors (`ErrRunConflict`,
`ErrRunNotFound`, `ErrRunWriteMissed`, `ErrReadScopeFixed`) and domain types.

## Seams

- `DBTX`: `pgxpool.Pool`, `pgx.Tx`, `ScopedPool`, and mocks in unit tests. Real.
- `ValueSealer`: seals secrets (`projects` provides it). Real.

## Edges

Imports `domain`, `dbscan`, `crypto`, `config` and `wake`. Imported by almost everything
else; the import rules are enforced by `internal/depguardcheck`.

## Data

Every table of the product, by area: runs (`runs`, `run_attempts`, `run_slots`, `run_parked`, the child
tables), jobs and versions, pipelines and their step runs, `timers` and dead letters, the event outbox
and the Record, webhook and notification deliveries, the delivery pause and the review of webhook URLs, API keys, support grants, RBAC, projects, environments and secrets,
usage and cost (`usage_daily`, `usage_leases`, `billing_cost_events`, `cost_*`), idempotency keys, workers,
and the retention sweeps. The schema is the embedded migrations (`apps/strait/migrations`); a database
created by Strait v1 is refused.

## How it works

1. A caller builds a scope from the credential it checked and calls a `...Scoped` method (or sets a context
   scope on the transaction). The method binds the scope's ids as parameters and filters on them, and
   `forWrite` or `forRecord` binds the row level security project around the statement in one batch, so no
   round trip is added and no pooled connection carries a project to its next user.
2. Row level security is the second fence (`app.current_project_id` or `app.platform_scope`). Dispatch,
   timer and background pools connect with the platform scope as a startup parameter; the API, trigger and
   analytics pools have none.
3. A state move is one compare-and-set statement: `WHERE state = from AND claim matches`, with the side rows
   (the job's webhook, circuit close, dead-letter trim, cost) written by the same statement. `MoveRuns` sends a batch
   as one statement over `moveRunsSQL`, fencing each row on its own.
4. A claim of rows without `SKIP LOCKED` (webhook and notification deliveries, log drains, audit dead
   letters, worker task results) follows [rowclaim](../../specs/rowclaim/README.md): read the free rows with no
   lock, lock each in key order, check it is still free once all are held, and write the lease.
5. Leader work (timers, the schedule leader, the queue ticker, the reaper, the relay) runs on a lock session that is pinged and
   leased, never on a pooled connection.

## Invariants and gotchas

- The trace of a run is stored with it as W3C headers: `_trace_parent` and `_trace_state` in the metadata of a job
  or workflow run, `runs.trace_context` for a pipeline run. `trace_context.go` is the one writer and reader of that
  form. The statements that write `event_outbox` fill `trace_context` from the row of the run in the same statement,
  so no event costs a read, and the claims of webhook and notification deliveries return it.
- **A debug bundle is one read-only snapshot.** `ReadDebugBundle` holds one transaction while its callback walks the
  parts, and gives the rows as they arrive. It checks a hidden dead letter and the environment itself, except that
  of a pipeline run, which the API checks. `runs.debug_since` is when debug mode was last turned on for a run.
- **A support grant is open by the clock of the database.** `GetOpenSupportGrantByHash` and `RecordSupportRead` both
  check it, and nothing caches it. The second holds the grant while it writes the Record entry, so no read is
  recorded after a revoke.
- **Debug mode gates resource samples.** The SDK routes ask `IsActiveRunInDebugMode` before they store one.
- `Cooldown` coalesces writes that repeat on every request into one per id, value and window, in
  one process: an API key's `last_used_at` here, and the known actor the API writes. `Claim` before
  the write and `Forget` when it fails.
- **A lost worker's workflow run follows rule 5 of `specs/workflowcall`.** `RequeueOpenWorkerTasks` and the stale
  sweep requeue it with the job runs: on the same attempt when its claim saved a step, on the next when the call
  was empty, and an empty call with no attempt left stays running for the reaper. `ServedWorkflowVersions` tells
  the workflow engine whether a live worker serves a code version; `workers.code_version_since` dates the
  version a worker runs, so the run moves only to a version a live worker has served for the whole minute.
- **A worker's save names no attempt.** `WorkflowSave.Attempt` and `WorkflowWaitOpening.Attempt` are 0 for a save
  sent on a stream, and both take the one open attempt of the claim; the claim generation is the fence. An
  opening that names an attempt must name the run's.
- **A missing record is a typed error.** A getter of one record by its id returns its `Err...NotFound`. A
  lookup that asks whether a record has something (a checkpoint, an event wait, an open worker task) returns
  nil and no error. `nil_id_integration_test.go` lists both kinds with the nil UUID; add a new getter there.
- **Scope guards (tests, not conventions).** `TestScopedWritesBind` fails for a scoped or `projectID` write
  that does not bind its project; a method may stay unbound only if it is in `takesProjectUnbound` or
  `boundByCaller` in `scoped_write_test.go` with a reason. `unscoped_queries_test.go` reads every file of the
  package: a query takes a scope, or is listed in `unscopedReads` (Get, List, Count) or `unscopedStatements`
  under how its tenant is bound. `platformAccess` in `scoped_access_test.go` lists every function that asks
  for the platform scope.
  `TestRLSEveryPolicyBlocksCrossProjectWrites` tries an insert, update and delete of another project's row on
  every table with a policy, and `isolation_harness_test.go` lists the one table that has none. A request
  never holds a `SystemScope`.
- **Worker identity is persisted.** `workers.api_key_id` keeps the key that owns a live stream; `RegisterWorker`
  refuses another key while the row is live or holds an open task, and a composite key keeps a job's environment
  and group inside its project. Audit details are redacted for values and map keys before storage and logging.
- **A bound scope filters on `environment_id`.** A scoped read, update or delete of an environment-level
  table appends `inEnvironment(&args, column, environmentID)`, which adds nothing for a project scope. An
  insert fills the column from a row the statement already reads, else from `callerEnvironment(ctx)`.
  `environment_isolation_integration_test.go` drives every table with the column from a second environment,
  or names why a bound key never reads it. Which table takes its value from where is in
  [data and tenancy](../../docs/architecture/data-and-tenancy.md#project-and-environment). An event
  subscription has no column: a bound scope filters it by the job, pipeline or workflow it starts
  (`subscriptionTarget`).
- **A write that carries its project in a struct** binds it with `q.forRecord(ctx, record.ProjectID)`, which
  compares it with the project the context names and refuses a mismatch with `ErrScopeMismatch` before the
  database sees it.
- **The run state moves only along `domain`'s table, and every move by a claim holder is fenced** on its claim
  generation. A repeat of a move that already happened succeeds. `engine_read_scope_test.go` lists the reads
  by id the engine, worker, scheduler and gRPC server still make unscoped.
- **Batched moves.** A batch writes the fields of `RunFields` and no other, answers each move alone, and its
  second return is a failure of the batch itself, after which some moves may have committed and a repeat is
  safe. A move into `dead_letter` trims the queue in the same transaction.
- **One walk cancels the runs below a run** (`cancelDescendantsOf`, `run_deadline.go`). It goes on below a finished
  run and repeats until it reads no unfinished run, because a child may start a run while the statement waits for
  that child (`specs/cancel-tree`). `CancelDescendantsOfRunsScoped` stays in one project. A caller that cancels
  the runs above in the same transaction calls `LockRunTreesScoped` first, so that it cannot deadlock with the end of
  an awaited child (`specs/lockorder`), or `LockRunTreesToCancel` when workflow runs are among them, whose cancel goes
  into other projects. Each cancel returns the jobs it ended runs of: the caller releases what waits for them.
- **Every statement that ends a run records its cost** (`run_charge.go`): the move of one run, the batch and
  the set cancels, so a caller cannot leave it out. A run that made a call is charged once, however it ends,
  with the ledger row when no budget or reservation applies and a debt row otherwise (`RunMove.Charge` reports
  which). The sender records the call, nothing infers it: `RecordCallsSent` and `RecordCallSent` (HTTP) and `CreateWorkerTask`
  (worker) set `run_attempts.target` right before the call, and `WithdrawCall` clears it when the call was
  refused before anything was sent. A run with no attempt that has a `target` is not charged.
  The batch never waits for a lock and records nothing when an attempt is locked; the single record waits.
  Both commit asynchronously (`commitsAsync`, as a heartbeat does) unless they join a caller's
  transaction: a database crash can lose the record and with it that run's charge, never the run.
  `run_charge_writers_test.go` lists every statement that writes `runs`; a new one states its cost decision
  there.
- **The end of a job run writes the job's webhook** (`runJobWebhookEffect`), whoever ends it, with the attempts of
  `SetWebhookMaxAttempts`. A `Queries` that can end a run is given them, or uses 3. The row has no secret: the delivery
  worker signs it with `OpenProjectWebhookSecrets`, where a secret that does not decrypt is an error and never none.
- **A run statement carries only the effects a row of it can have.** Each data-modifying CTE costs the
  statement the setup of its table and fires that table's statement triggers even when it writes no row, so
  the run insert (`runInsertStatements`, 32 shapes by key, spawn, running, link and who asked), the claim
  (`RunClaimEffects`) and the batch of moves (`runBatchStatements`, 16 shapes by circuits, a final move,
  a move into running and a move with no fence) leave out the slot, attempt, child count, job webhook, circuit and cost effects that
  none of their rows can have. A parameter only some shapes use comes last (the insert's heartbeat, then who asked), so
  the statement never leaves a gap in its numbering. A new effect on these statements joins a shape, and
  `run_slim_statements_test.go` and `TestRunInsertSQLMemoMatchesTheBuilder` fix which shapes carry which.
- **The run intake inserts any number of runs with one statement** (`run_intake.go`). One body has two
  forms: `InsertRuns` sends one `unnest` array per column, and `PrepareRunInsert` sends plain values,
  because Postgres plans a statement with array parameters again on every call, which a single trigger would
  pay for each time. Job, version and canary are read once per distinct source, not per run. A column joins
  `runInsertInputColumns` and `runInsertColumnSet` together. The columns point into the runs, so the statement is
  sent before a run changes. `ClaimJobKeys` (`trigger_keys_batch.go`) is the same for idempotency keys: it
  answers, per claim, with the run that already holds the key.
- **An update of a row others rewrite never joins `changed`.** `changed` is a union that is inlined where
  it is read. When a concurrent write (a heartbeat on an attempt) lands after the statement's snapshot,
  Postgres checks the new row against the row it was joined to, cannot find that row again in the union,
  and skips the update without an error. `run_attempt_close` joins the materialized `run_closing`; a new
  update or delete of that kind does the same, or reads `moved`.
- **A query that finds runs by state names `index_state` too.** It reads `active` for queued and for running
  runs, `pipeline_` and the state for a pipeline run and the state itself for every other, and the state indexes of `runs` name it instead of `state`, so a
  claim is a HOT update that writes no index. `state` stays in the query and decides. `internal/runstatelint`
  fails the test run for a query with `state` alone; one that another index serves says which in a
  `// state-ok: <reason>` comment above it. An index that names `state`, also in its predicate, makes every claim
  write all the indexes again.
- **`runs` has one `CHECK`.** Each one is planned again by every statement that writes a run, so a new rule
  goes into the function `run_rules_hold` and not into a check of its own.
- **A step's job run has no `parent_run_id`.** A parent waits for its children and ends them, which the pipeline does for
  its steps. `runs_any_kind.go` shows the pipeline run of the step as the parent, and its filters for a parent and for
  top level runs read both links. The step names only its last job run, so the earlier ones are found by
  `runs.pipeline_step_run_id`.
- **A pipeline run is a row of `runs` that the run calls do not find.** Reads, lists, exports, counts, moves,
  the retention and the dead letter calls leave out kind `pipeline`, and `GetRun` answers `ErrRunNotFound` for
  one. A count that must stay inside an index names `RunCalledIndexStates` instead of `kind`. Three things take
  every kind: the sweep of idempotency keys, the check for open runs of `DeleteProject`, and the project purge.
  `run_kinds_integration_test.go` calls each group with pipeline runs beside the job runs.
- **A read of runs for a caller leaves out the hidden ones** with `visibleRun`, and a read of event waits with
  `visibleWait`. `GetRun`, `GetRunScoped` and `GetRunsByIDs` return a hidden run, because the engine reads the
  parents and dependencies of other runs with them: a caller that serves one asks `ListHiddenRunIDs` first. The
  dead letter lists show hidden runs on purpose.
- **A pipeline run writes its own events.** The calls that create, move, undo and delete one name `runs` with
  kind `pipeline` and write one `pipeline_run.*` event in the same statement, with `pipelineRunEvents`. No
  trigger does: a new writer that leaves it out loses the event.
- **`domain.PipelineRun` keeps the names the API uses.** `pipelineRunColumns` and `scanPipelineRun` read it from
  `runs`: the pipeline is `definition_id`, the status is `state`. `undo_on_failure` is read from the pipeline version and `waits_for_undo_of` from
  `pipeline_undo_waits`. `runs` has no foreign key to `pipelines`, so
  `CreatePipelineRun` locks the pipeline and answers `ErrPipelineNotFound` when it is gone.
- **A move that names no claim looks for a later one.** It can wait for the run while the run is requeued and
  claimed again, and its snapshot does not show the slot and the attempt of that claim. `runLateClaimEffect`
  frees them. A move fenced on its claim or on the holder's silence is refused then, and does without
  (`runMoveIsFenced`).
- **Queued and running runs are counted from the slots** (`run_counts.go`). Running is the slots whose run is
  `running`, queued is the active runs less those, both in one statement. Every running run has a slot, so a
  quota never counts too few; a count still looks at the state of each slot's run and never counts slots
  alone. A new count builds on `runningRunsOf`, `RunningRunsSQL` or `CountQueuedRunsSQL`.
- **The database clock decides due.** Statements add a delay to `now()`; a caller that has a `time.Time` on
  its own clock hands it over and the store converts it to a delay (`db_clock.go`), so a skewed process moves
  neither the delay nor the due time. What deletes by age reads `DatabaseTime`, and `CostBudgetSet.Now` is
  the clock a budget's day or month and a cost's date follow.
- **Usage and budget rows are sharded.** `usage_daily` is up to 16 rows per key, written on shard
  `mod(pg_backend_pid(), 16)` and never read back by a writer; a lease counts into 64 shard rows; budget counter
  shards follow the same rule. A total is always the sum of its shards. Lock order for a cost path: the seed
  lock, the run's cost lock, the reservation row, the counter rows (organization first), then run and hold
  rows.
- **A write of every setting of a row compares the row with the copy it was made from** (`row_edit.go`,
  `specs/row-edit`). `UpdateJob`, `UpdatePipeline`, `PublishPipeline`, `UpdateEnvironment` and `UpdateJobGroup` return
  `ErrRowChanged` when `updated_at` or the version moved. So a statement that changes a setting of one of these rows
  sets `updated_at`, and `LockForEdit` takes the project's tree or graph lock before the row.
- **Claimed tables lock in key order.** Every statement that writes several rows of a claimed table locks them
  in id order too, or a claim and a writer can wait on each other. `claimedTableWriters` in
  `writer_lock_order_test.go` lists every such writer.
- **The configuration of a project has one lock, and it comes first.** `LockProjectConfig` takes it alone for what
  writes a project as a whole: the apply of a bundle and the promote or rollback of a deployment. Every write of a
  job, a job group, an environment, an environment's secret or a published pipeline shares it
  (`ShareProjectConfig`, `changeConfig` in `project_config_lock.go`), before a row and before the locks of the
  limits, the environment tree and the pipeline graph. A new write of a field that a bundle holds shares it too
  (`specs/bundle-apply`). A transaction that shares the lock cannot take it alone.
  `ReadProjectConfig` reads everything a bundle can name, inactive subscriptions and schedules included, and is one state only
  under `LockProjectConfig`.
- **A schedule follows its target** (`schedule_resources.go`, `schedules.go`). A create, change, pause, resume or delete
  shares the configuration lock, locks the target and then the schedule, so the limit of 100 holds under parallel
  creates. Whatever locks several schedules locks them in the order of their ids, after the admission lock, the settings
  row and the targets it needs (`specs/schedule-locks`). Each of these writes changes
  `next_fire_at` or deletes the row, and that value is the fence of a fire: `MoveSchedules` leaves a changed row alone, and
  a pipeline or workflow run of `WithScheduleFire` is refused with `ErrScheduleChanged` (`specs/schedule-edits`). A new
  write to a schedule that should stop a fire has to change `next_fire_at` too. A run keeps the id and the name of its
  schedule, with no foreign key, after the schedule is gone.
- **Session advisory locks live only where the session is kept alive.** `TestTRIG034_*` in `lock_guard_test.go` fails for a
  `pg_advisory_lock` outside `lock_session.go`, the relay and timer listeners, and the files it names.
- **Sweeps are bounded.** Every background delete is a bounded statement in a short transaction of its own and
  takes no queue-style locks (`sweeps.go`; `specs/retention`). It keeps a replay while its original exists,
  because the replay is the only record that a dead letter was replayed (`specs/replay-retention`).
- **A run's rows without a foreign key go with it.** `sweepRunSideTables` lists the tables that hang off a run by
  `run_id` with no foreign key, among them the workflow journal `workflow_run_steps` and `workflow_run_pauses`;
  `runDeleteSQL` and the project purge delete their rows with the run. A new such table goes in the list, or its
  rows outlive their run. The journal rows of a workflow run also weigh in the retention batch.
- **The workflow journal has a partition for each UTC day of run ids.** `EnsureWorkflowJournalPartitions` makes
  the coming days, and skips a day whose run ids already have rows in the default partition;
  `DropEmptyWorkflowJournalPartitions` drops an old day only when it is empty, locking the parent before the day as
  a save does, with a lock timeout of one second (`workflow_journal_partitions.go`). Both run as the server's role
  through the `SECURITY DEFINER` functions of the journal migration, which `strait_grant_app_role` grants.
- **Lists page by keyset** on a unique last column (`keyset.go`), never by timestamp alone.
- **Ids are UUIDv7 `uuid` columns; `""` in Go is `NULL`** (`dbscan.NilIfEmptyString`). A malformed id in a path is
  answered 404 by the router before any statement runs; one that reaches a statement from a query, a header or a
  body fails it with `22P02` (or `22021` for a NUL byte), which the API turns into a 400.
- **A constraint violation is the caller's mistake, and the API says so.** A unique or foreign key violation
  fails the statement and aborts the request transaction, which the API rolls back on every 4xx. The store keeps
  no handling of its own for that: no `ON CONFLICT DO NOTHING` that hides a violation, no savepoint.
  `RefusalOf` (`refusal.go`) classifies the error a call returned: 409 (a duplicate, or a row still referenced)
  or 400 (a reference to a row that does not exist, a value that cannot be read or stored: class 22, except a
  division by zero), with a message that names no constraint. The API applies it to the cause of a 500 it is about to answer. A store call returns a sentinel
  error only where the handler needs a message that names the conflict ("a job with this slug already exists"),
  and it maps the violation to that sentinel by the name of the index (`violatesUnique` and the names in
  `pg_errors.go`), never by "any unique violation". The sentinel keeps the violation as a second cause
  (`refusedAs`), so `RefusalOf` still sees it.
- **A migration is never edited once applied,** and each has an up and a down file
  (`docs/contributing/migrations.md`).

### Failure modes and recovery

- A lock session that dies silently frees its lock within the lease (20 s by default); the holder notices
  within 10 s (`specs/leader-failover`).
- A pool full of transactions that each wait for a second connection stalls; transactions use one connection
  and leader passes use the lock pool (`specs/lock-sessions`). Waiting for work of another caller that needs a
  connection stalls the same way: ask `HoldsConnection` first, as `cache.LoadOnce` does.
- A trigger request does all its work on its path's own pool in a `TriggerContext`, which moves it to the
  trigger pool (`ScopedPool.WithTriggerPool`). Mixing the two pools in one request would let triggers and
  other requests wait for each other (`specs/path-pools`).
- Postgres keeps the plan a connection made while the tables were nearly empty until they are analyzed
  again. The dispatch pool therefore plans without sequential scans, hash joins and merge joins, and keeps
  one generic plan per statement (`plan_cache_mode`). Its statements also look a run up by id with any other
  condition on it written as `(...) IS TRUE`, which no index can answer. That is all a pool behind a
  transaction pooler gets.
- A transaction aborted by a serialisation failure or deadlock is retried by `RunInTx` with backoff, and
  returned as `ErrTxConflict` when it gives up.
- `RetryableWriteError` says whether a write that ends the work of a call is worth making again, a lost connection
  included, and `RefusedValue` whether the database refused a value and will refuse it again. Repeat only a write
  that is fenced: the first may have committed.
- A batch statement that fails leaves moves committed or not as a unit of the statement; callers repeat it.

### Tuning

| Variable | Default | Effect |
|---|---|---|
| `DB_MAX_CONNS`, `DB_MIN_CONNS` | 50, 10 | Total connections and the floor; below 16 one shared pool serves every path, beside 3 or 4 lock sessions when the process runs the scheduler. |
| `DB_API_MAX_CONNS`, `DB_TRIGGER_MAX_CONNS`, `DB_DISPATCH_MAX_CONNS`, `DB_TIMER_MAX_CONNS`, `DB_BACKGROUND_MAX_CONNS`, `DB_ANALYTICS_MAX_CONNS`, `DB_LOCK_MAX_CONNS` | 0 | Pin one pool; 0 takes the share `PlanPools` gives it in the mode (`pool_split.go`). |
| `DB_STATEMENT_TIMEOUT` | 30 s | Per statement. |
| `DB_IDLE_IN_TRANSACTION_TIMEOUT` | 30 s | Ends a transaction left open. |
| `DB_LOCK_TIMEOUT` | 5 s | Wait for a row lock. |
| `DB_TRANSACTION_TIMEOUT` | 60 s | Longest transaction. |
| `DB_MAX_CONN_LIFETIME`, `DB_MAX_CONN_IDLE_TIME` | 30 m, 5 m | Connection recycling. |
| `DB_PGBOUNCER_MODE` | false | `DATABASE_URL` goes through a transaction-mode pooler; `api` mode only, and needs `DATABASE_DIRECT_URL`. |
| `DB_PGBOUNCER_PREPARED_STATEMENTS` | false | The pooler tracks prepared statements. Without it queries use the unnamed statement (`unpreparedExecMode`), never the simple protocol, which sends JSON bytes as `bytea`. |
| `DATABASE_URL`, `DATABASE_DIRECT_URL`, `DATABASE_PLATFORM_URL`, `DATABASE_PURGE_URL` | none | The pools' endpoints and roles. |

The complete list, with admission settings, is on the
[environment variables page](../../../docs/configuration/environment-variables.mdx). Cost and throughput of
statements per run are in [capacity](../../docs/perf/capacity.md).

## Testing

Unit tests mock `DBTX`. `-tags integration` runs the real SQL against PostgreSQL through `internal/testutil`;
most of the package's files have an `_integration_test.go` twin, including the scope, RLS, claim and lock
tests above. `planetscale_test.go` (`-tags planetscale`) runs by hand against a PlanetScale branch, and no
CI job runs it. `schema_conformance_integration_test.go` reads the catalog and holds the id and policy rules.
`internal/crash` kills processes around the statements that move many runs. Models that describe store
statements: `specs/rowclaim`, `specs/runs`, `specs/moves`, `specs/usagelease`, `specs/budgets`, `specs/runcost`,
`specs/retention`, `specs/deadletter-trim`, `specs/lock-sessions`, `specs/leader-failover`, `specs/purge`,
`specs/key-hint`. Scenario ID prefixes: `DB`, `RUNS`, `DUR`, `TRIG`.

## Changing it

A new tenant table needs `id uuid DEFAULT uuidv7()`, a `project_id` and an RLS policy, a `...Scoped` method, an
entry in the isolation harness, and a migration pair. An environment-level one also needs `environment_id`,
indexes that lead with `(project_id, environment_id)`, and an entry in the environment harness. A new scoped write is bound by `forWrite`; a method
that cannot be goes on the allowlist with its reason. A change to a move, the claim fence or the batch changes
`specs/runs` and `specs/moves`. A new claim of rows follows `specs/rowclaim` and registers in
`claimedTableWriters`.

What not to do: do not use `FOR UPDATE SKIP LOCKED` (`internal/skiplocklint`); do not take a `SystemScope` in
a request path; do not read one row of `usage_daily` or a counter shard as the total; do not write a run's
state outside a move; do not take a session advisory lock outside `RunWithAdvisoryLock`; do not edit an
applied migration; and do not add an unbounded delete.
