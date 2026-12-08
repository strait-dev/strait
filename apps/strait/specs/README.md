# Specs

Small TLA+ models of the state machines where the order of steps matters. A model checker tries
every order of steps in a model, so it reaches interleavings that tests rarely hit. A pass covers
the model at its bounds, not the code: each directory's README says what the model leaves out and
which function or statement each action stands for.

| Directory | Models |
|---|---|
| [runs](runs/README.md) | the life of one job run: claims, completion, cancel, retries, the reaper, dead-letter replay |
| [claim](claim/README.md) | the claims of one job's runs: ready events, heartbeats, leases derived from them, lost-worker reapers, retry release and concurrency slots |
| [queueroute](queueroute/README.md) | processes setting up a queue route, queue and consumer for the first time at once |
| [returnbatch](returnbatch/README.md) | the ready events behind a concurrency limit: parking, release, return, redelivery and the reconciler |
| [gatepark](gatepark/README.md) | runs behind a closed endpoint gate: refusals, the one probe, and the release when the endpoint answers |
| [sharedconsumer](sharedconsumer/README.md) | processes receiving under one consumer name while another moves its cursor |
| [parkorder](parkorder/README.md) | park locks taken by transactions that free slots of several jobs, one statement at a time |
| [moves](moves/README.md) | batched run moves: the completion coalescer, its per-row fence, crashes and shutdown |
| [lockorder](lockorder/README.md) | the row lock order of set moves, the reaper batch, the heartbeat batch, single moves, the end of an awaited child and the spawn counter |
| [deadletter-trim](deadletter-trim/README.md) | the dead-letter cap trimmed in the transaction of the move, with concurrent movers and kills |
| [schedules](schedules/README.md) | one leader firing schedules from their next fire time: handover, crashes, catch-up, overlap policies |
| [child-counter](child-counter/README.md) | the counter of a parent's open child waits: concurrent ends, event waits, lock order, crashes |
| [child-limit](child-limit/README.md) | the limit on the runs one run starts: racing spawns, rollbacks, retention |
| [workerliveness](workerliveness/README.md) | the batched write of a worker stream lease against disconnect cleanup and the lost-worker sweep |
| [outbox](outbox/README.md) | the event outbox relay: leader election, the fence, producers, sinks |
| [wake](wake/README.md) | the wake a node sends after its commits: coalescing, lost notifications and the poll |
| [job-stats](job-stats/README.md) | finished runs reaching the job health rollup exactly once through the outbox relay |
| [record](record/README.md) | the per-project hash chain: concurrent appends, crashes, retention, verification |
| [budgets](budgets/README.md) | one cost budget shared by runs: its counter row, reservations, cost settlement, expiry, held runs and their release |
| [runcost](runcost/README.md) | the flat cost of a finished run: its debt written with the result, the background write, the sweep and a kill at any step |
| [usagelease](usagelease/README.md) | one usage limit shared by nodes: leased slices, spends, the exact path, flush, return and expiry |
| [retention](retention/README.md) | run retention against idempotency keys, replays and the ready-event sweep |
| [logdrain](logdrain/README.md) | a log drain's durable cursor: the relay's feed, leases on several nodes, retries and refused runs |
| [logdrainpending](logdrainpending/README.md) | which log drains a claim reads: the fed mark beside the cursor, and the sweep that clears it |
| [webhooks](webhooks/README.md) | webhook delivery claims: leases, the per-host bulkhead and outcomes written together |
| [webhookclaim](webhookclaim/README.md) | which hosts one node claims webhook deliveries from: the window, the bounded host walk and reserved slots |
| [rowclaim](rowclaim/README.md) | how nodes lease rows without SKIP LOCKED: a lock-free read, key-ordered locks, a check after the lock |
| [webhookbreaker](webhookbreaker/README.md) | one endpoint's circuit breaker on several nodes, with half-open probes |
| [debounce](debounce/README.md) | a debounce key's pending row: triggers, the poller and the sweep |
| [purge](purge/README.md) | the purge of a deleted project against a revive, a run insert and a crash, and the delete of its Record |
| [delete-alert](delete-alert/README.md) | the sweep that tells the operator about a project delete, against revives, a second scheduler and a crash |
| [triggers](triggers/README.md) | idempotency keys under concurrent triggers, debounce bursts, event fan-out under redelivery |
| [redelivery](redelivery/README.md) | which stored event outcomes a redelivery by another key may replace |
| [drain](drain/README.md) | one executor's shutdown while it claims and runs jobs, and a cancel between a claim and the call |
| [timeline-export](timeline-export/README.md) | the relay's analytics export of run rows and paged timelines, against outages and refused rows |
| [spawn-wait](spawn-wait/README.md) | runs that await a child: the event trigger limit, the resume and the timer of expired waits |
| [request-keys](request-keys/README.md) | one `Idempotency-Key` header across requests with the same or different bodies |
| [workflow-canary](workflow-canary/README.md) | a workflow canary moved by operators and by the health evaluator of several replicas |
| [child-resume](child-resume/README.md) | which finished child may queue its waiting parent, and when the repair of a received event may |
| [wait-lock-order](wait-lock-order/README.md) | the row locks of a run and its event wait across a send, a finished child and a timeout |
| [step-wait-send](step-wait-send/README.md) | an event sent to a workflow step: the wait and its step, a crash and a cancel |
| [dependency-release](dependency-release/README.md) | which waiting run a finished job dependency may queue |
| [redisadapter](redisadapter/README.md) | a node's Redis subscription (resubscribe, ring drops, L1 flush) and the breaker in front of Redis commands |
| [ratelease](ratelease/README.md) | a rate limit window in Redis and the slices of it that API nodes lease and spend on their own |
| [connlease](connlease/README.md) | a worker stream renewing the connection slot it holds while Redis comes and goes |
| [project-state](project-state/README.md) | the cached project state gate on several nodes: a suspension against reads in flight and lost invalidations |
| [revoke-barrier](revoke-barrier/README.md) | a revoked API key against its shared cache entry: the barrier write, its fallbacks, and what the handler answers |
| [key-hint](key-hint/README.md) | the guess about an API key's project that lets its quota be read with the key: a wrong guess never applies, and a revoked key is refused whatever the hint says |
| [lock-sessions](lock-sessions/README.md) | scheduler leader lock sessions against the background connection pool: no pool deadlock |
| [route-setup](route-setup/README.md) | the first setup of a queue route against callers that hold a transaction and a small pool: no pool deadlock |
| [admission](admission/README.md) | the last free place of a project run quota, wanted by schedule fires and API triggers: one lock order for both |
| [cron-shards](cron-shards/README.md) | schedule fire workers that own disjoint projects: no quota overrun, no double fire, no waiting for another worker, no deadlock |
| [leader-failover](leader-failover/README.md) | a singleton loop whose lock session dies silently: the holder stops within a bound and a standby takes over within another |
| [depwait](depwait/README.md) | runs held on job dependencies: the gate read, the release pass after a dependency ends, a crash between them, the window of the list, and the sweep that repairs all three |
| [job-chain](job-chain/README.md) | a run that chains to another job or workflow: the pending-chain row written with the ending move, a crash before the start, the relay, a start that stalls past its grace, and one start per source run |
| [workflowrun](workflowrun/README.md) | a workflow run and its step runs against the tables of `internal/domain`: pause, failure policies, timeouts, compensation, retry and the stalled-run pass |
| [auditgroup](auditgroup/README.md) | the group commit of worker lifecycle audit events: one transaction per batch, release after the commit, shutdown and crashes |
| [common](common/README.md) | not a model: the run, workflow run, step run and journal step state machines and the failure-reason rule, every one taken from `internal/domain` |
| [db-admission](db-admission/README.md) | the API's admission slots per request class: a bounded line, grants, releases and the end of a wait |
| [steptransition](steptransition/README.md) | one workflow run: step transitions, timers, kills between transactions, retries and the dead letter |

## Running

Install the checker once (`npm install -g everystate`), then:

```sh
cd apps/strait
make specs                                    # every configuration, about two minutes
everystate -config specs/runs/RunsBrokenUnfenced.cfg specs/runs/Runs.tla      # one of them
```

`everystate` prints the shortest list of steps that breaks a property.

## One run state machine

Every model that moves a run takes its move table from [common/RunFSM.tla](common/README.md) and
checks each step of its run state with `RunMovesLegal`. Two Go tests keep the table and the models
honest:

- `go test ./internal/domain/ -run TestSpecs` derives the table from `internal/domain/run_state.go`
  and fails when `RunFSM.tla` differs, when a spec writes a move table of its own, and when a spec
  that names a run state does not check its steps against the table.
- `go test ./internal/docscheck/ -run TestSpecREADMEs` fails when a Go file or Go name in a spec's
  "What each action stands for" table no longer exists, so a refactor that renames or deletes the
  function behind an action sends the author back to the model.

## Configurations

| Name | Meaning | Expected |
|---|---|---|
| `<Name>.cfg` and other plain names | the code as it is, with the promises that hold | passes |
| `<Name>Broken*.cfg` | a realistic mutation of the code, to show the check can fail | violation |
| `<Name>Finding*.cfg` | the code as it is, with a promise it does not keep | violation |
| `<Name>Fixed*.cfg` | the model with the suggested fixes switched on | passes |
| `<Name>Live*.cfg` | the code with the loops, timers and wakes fair, checking that something good eventually happens | passes |
| `<Name>BrokenLive*.cfg` | the same with a loop or a wake that is not fair | violation |

`scripts/check-specs.sh` enforces the last column.

## When you change modelled code

1. Read the "What each action stands for" table of the spec and change the actions that moved.
2. Run `make specs`.
3. When a fix makes a `Finding` configuration pass, make the fixed behavior the model's only
   behavior, move the property into the main configuration, delete the `Finding` configuration, and
   update the directory's README.
4. A violation on a model that matches the code is a bug to report. Do not weaken the property or
   the model to get a pass.

## What the models do not prove

- A pass is the model at its bounds (one run, two or three executors, one fault), not the code.
  Each directory's README lists what it leaves out.
- Time is a counter or "fresh or old", never a clock, so no model compares two clocks. The code
  compares against `now()` in the database; a node whose wall clock jumps changes nothing a model
  reads, and a clock that jumps forward is the same as every timer firing in turn.
- A crash is a step only where the code has more than one commit. A crash before a commit changes
  nothing; a crash after it is the next step. Work that follows a commit in the same process and
  that no loop repairs is where a crash matters: `depwait` is the one model of it.
- Liveness is checked only where a README says so (`RunsLive.cfg`, `DepWait*.cfg`, the properties
  named `...Eventually...` or `EveryRunEnds`), under the fairness the spec states.
- The workflow run and step run tables and the failure-reason rule are linked to the Go code by
  the tests of [common](common/README.md). The job runs of a workflow step are the states of
  [runs](runs/README.md).

## Audit of 2026-12-08

Each model was read against the code at `89b4f1ee7`. Drift that changed a model:

| Model | Drift | Change |
|---|---|---|
| runs | no start in `waiting` (job dependencies), no snooze, no wake by wake time, no ending without attempts spent, no dead-letter cap, no bulk cancel, no retention | actions, `RunsFull.cfg`, `RunsLive.cfg`, three mutations |
| retention | the dead-letter replay requeued the run in place; the code creates a new run without the key | `InPlaceReplay` mutation only; the main model has no replay of the first run |
| claim, gatepark, moves, returnbatch, budgets, spawn-wait, child-resume | a private idea of which run moves are legal | `RunMovesLegal` from `RunFSM` |
| child-resume | the child's tell to its parent was assumed to happen | `Forget` action, `ChildResumeBrokenNoTell.cfg`; the code now ends the child and resumes its parent in one statement |
| depwait (new) | nothing modelled the release of runs held on dependencies | three findings, repaired by the sweep (round 2) |
| workflowrun (new) | nothing modelled the workflow run and step run state machines | `WorkflowFSM`, `StepRunFSM`, `StepFSM`, three findings in the engine |
| logdrain | the cursor passed a run given up on with no audit entry in the model, and a lone run whose sends kept failing was never given up on | `Audit` action, `GiveUpAfter`, `LogDrainBrokenUnrecorded.cfg`, `LogDrainFindingOutageGivesUpRuns.cfg` |
| wait-lock-order, webhookbreaker | the README left out `ResumeFromReceivedWait`, and said `Reachable` and `RecordSuccess` act alike | README only |
| runs | the reason rule was written by hand | `FailureReason.tla`, linked to `CheckRunFailureReason` and the CHECK constraints of `runs` |

Findings in the code, each with a `Finding` configuration that fails today, except the ones marked fixed:

1. Fixed in round 2. A run held on dependencies could wait for ever: the release was one
   post-commit call (`tryReleaseDependencyRuns`, `internal/workflow/callback.go`) with a list of
   1000, and no loop repaired it. `DependencyRelease` (`internal/scheduler/dependency_release.go`)
   now pages every held run under one leader lock. `DepWait.cfg` and the three single-cause
   configurations pass; the `DepWaitBrokenNoSweep*.cfg` mutations fail. The callback is untouched.
2. `ChildResumeFindingNoTell.cfg`: a child that ended through the executor, the worker plane or the
   reaper did not resume a parent that awaited it; only the SDK handlers called `tellParent`.
   Fixed: the statement that moves a child into a final state resumes its parent
   (`end_awaited_child`), so `ChildResume.cfg` has no step that loses the tell and
   `ChildResumeBrokenNoTell.cfg` keeps the old behaviour as a mutation.
3. Not modelled, from reading the code: job chaining (`OnCompleteTrigger`, `internal/worker`) starts
   the next job from the process that ended the run, after the commit, with no outbox row and no
   repair loop, so a crash there loses the chained run. The pipeline work replaces chaining.
4. `WorkflowRunFindingWaitTimeout.cfg`: an approval or event wait that times out, or an event
   trigger that is canceled, fails a `waiting` step run, which the step run table does not allow;
   the store does not check the table. See [workflowrun](workflowrun/README.md).
5. `WorkflowRunFindingRetryRefused.cfg`: the retry-step and replay-subtree routes reset an ended
   step to pending and reopen a failed run, and the store and `ValidateWorkflowTransition` refuse
   both, so every call answers 409. The API tests mock the store and miss it.
6. `WorkflowRunFindingFailWhilePaused.cfg`: a step that fails while its run is paused cancels the
   open steps and leaves the run paused with nothing to resume, until a resume and the stalled-run
   pass close it. A delay of `WF_STALL_THRESHOLD`, not a lost run.

Findings 4 to 6 are in the workflow engine and are reported, not fixed here.
7. `LogDrainFindingOutageGivesUpRuns.cfg`: a drain gives up on a lone run after 20 failed sends in a
   row, so an outage that answers only 500 passes every run it was asked for. The code writes the
   `log_drain.runs_dropped` entry first and the docs say so; the model now shows the loss and the
   entry.
8. `LockOrderBrokenChildEnd.cfg`: the statement that ends a child its parent awaits locked the child
   as a row it moves, then the counter and the parent inside `end_awaited_child`, outside the id
   order of the bulk moves. A bulk cancel of the parent and the child, with the parent first,
   deadlocked with it (RUNS-269, `TestEndOfAwaitedChildAndBulkMoveOfBothInOppositeOrders`, which
   failed on the code as it stood). Fixed in round 2: a statement that ends a child locks the counters of the
   awaited parents first (`runChildEndCounters`), and a set move also the moved rows and those
   parents together by id (`runChildEndLocks`), before the statement writes.

Read against the code and found in step: sharedconsumer, parkorder, wait-lock-order, webhookbreaker,
connlease, job-stats, leader-failover, request-keys, the flush of usagelease and the upsert of
debounce. The other specs were checked by name and by the commits that changed their code since
the audit base; they were not read line by line.
