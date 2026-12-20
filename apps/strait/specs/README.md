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
| [parked-keys](parked-keys/README.md) | which parked runs a release chooses when the runs of full keys fill the first look |
| [gatepark](gatepark/README.md) | runs behind a closed endpoint gate: refusals, the one probe, and the release when the endpoint answers |
| [projectturns](projectturns/README.md) | claims of the route every project shares: a batch held by one project's backlog, the look ahead for the runs of the others, and the turns they take |
| [sharedconsumer](sharedconsumer/README.md) | processes receiving under one consumer name while another moves its cursor |
| [parkorder](parkorder/README.md) | park locks taken by transactions that free slots of several jobs, one statement at a time |
| [handoffbatch](handoffbatch/README.md) | finished job runs handed on to their pipelines in batches: the bounded queue, its workers, a batch that fails, the step_advance timer and kills |
| [moves](moves/README.md) | batched run moves: the completion coalescer, its per-row fence, crashes and shutdown |
| [lockorder](lockorder/README.md) | the row lock order of set moves, the reaper batch, the heartbeat batch, single moves, the end of an awaited child and the spawn counter, and the same with pipeline runs in `runs` |
| [cancel-tree](cancel-tree/README.md) | the cancel of runs with the runs below them: spawns and ends during the walk, another project, a process that stops |
| [deadletter-trim](deadletter-trim/README.md) | the dead-letter cap trimmed in the transaction of the move, with concurrent movers and kills |
| [schedules](schedules/README.md) | one leader firing schedules from their next fire time: handover, crashes, catch-up, overlap policies |
| [schedule-edits](schedule-edits/README.md) | a schedule changed, paused, resumed, deleted or made again, and a target turned off, while a leader fires it, with handovers and crashes |
| [schedule-locks](schedule-locks/README.md) | the lock order of schedule batches, scheduled starts, triggers held to a limit and edits: admission, settings, target, schedules |
| [child-counter](child-counter/README.md) | the counter of a parent's open child waits: concurrent ends, event waits, lock order, crashes |
| [child-limit](child-limit/README.md) | the limit on the runs one run starts: racing spawns, rollbacks, retention |
| [workerliveness](workerliveness/README.md) | the batched write of a worker stream lease against reconnects whose row write is lost or late, disconnect cleanup and the lost-worker sweep |
| [outbox](outbox/README.md) | the event outbox relay: leader election, the fence, producers, sinks |
| [sinkowed](sinkowed/README.md) | one sink of the relay that cannot take its rows: what it is owed, its retries, outages, rows that can never be written, and a relay that is replaced |
| [wake](wake/README.md) | the wake a node sends after its commits: coalescing, lost notifications and the poll |
| [job-stats](job-stats/README.md) | finished runs reaching the job health rollup exactly once through the outbox relay |
| [record](record/README.md) | the per-project hash chain: concurrent appends, crashes, retention, verification |
| [record-keys](record-keys/README.md) | the key that signs the entries of a chain: derived, stored, rotated and remembered by processes with different secrets, with rollbacks |
| [budgets](budgets/README.md) | one cost budget shared by runs: its counter row, reservations, cost settlement, expiry, held runs and their release |
| [runcost](runcost/README.md) | the flat cost of a finished run: its debt written with the result, the background write, the sweep and a kill at any step |
| [usagelease](usagelease/README.md) | one usage limit shared by nodes: leased slices, spends, the exact path, flush, return and expiry |
| [usage-admit-order](usage-admit-order/README.md) | the locks of transactions that admit several runs on usage limits: leases, the exact path and the order of the projects |
| [retention](retention/README.md) | run retention against idempotency keys, replays and the ready-event sweep |
| [replay-retention](replay-retention/README.md) | a dead letter, its replay and the two retention ages: the replay is kept while its original exists |
| [logdrain](logdrain/README.md) | a log drain's durable cursor: the relay's feed, leases on several nodes, retries and refused runs, a pause, a drain that stops after it failed for long, and the age of its runs |
| [logdrainpending](logdrainpending/README.md) | which log drains a claim reads: the fed mark beside the cursor, and the sweep that clears it |
| [webhooks](webhooks/README.md) | webhook delivery claims: leases, the per-host bulkhead and outcomes written together |
| [webhookclaim](webhookclaim/README.md) | which hosts one node claims webhook deliveries from: the window, the bounded host walk and reserved slots |
| [rowclaim](rowclaim/README.md) | how nodes lease rows without SKIP LOCKED: a lock-free read, key-ordered locks, a check after the lock |
| [webhookreview](webhookreview/README.md) | the approval of a webhook URL against deliveries to it that are being written |
| [webhookbreaker](webhookbreaker/README.md) | one endpoint's circuit breaker on several nodes, with half-open probes |
| [debounce](debounce/README.md) | a debounce key's pending row: triggers, the poller and the sweep |
| [batch-flush](batch-flush/README.md) | the buffered batches of a job: flushes beside a pause, the queued run quota, an API trigger and a failure |
| [purge](purge/README.md) | the purge of a deleted project against a revive, a run insert and a crash, and the delete of its Record |
| [delete-alert](delete-alert/README.md) | the sweep that tells the operator about a project delete, against revives, a second scheduler and a crash |
| [triggers](triggers/README.md) | idempotency keys under concurrent triggers, debounce bursts, event fan-out under redelivery |
| [event-signature](event-signature/README.md) | the replay claim of a signed event beside the commit of its request: overlapping deliveries, failed commits, kills |
| [redelivery](redelivery/README.md) | what several senders of one event do for targets that only some of them reach |
| [drain](drain/README.md) | one executor's shutdown while it claims and runs jobs, and a cancel between a claim and the call |
| [timeline-export](timeline-export/README.md) | the relay's analytics export of run rows and paged timelines, against outages and refused rows |
| [spawn-wait](spawn-wait/README.md) | runs that await a child: the event trigger limit, the resume and the timer of expired waits |
| [request-keys](request-keys/README.md) | one `Idempotency-Key` header across requests with the same or different bodies |
| [pipeline-canary](pipeline-canary/README.md) | a pipeline canary moved by operators and by the health evaluator of several replicas |
| [child-resume](child-resume/README.md) | which finished child may queue its waiting parent, and when the repair of a received event may |
| [wait-lock-order](wait-lock-order/README.md) | the row locks of a run and its event wait across a send, a finished child and a timeout |
| [event-wait](event-wait/README.md) | one event on a key: the waits that are open, a wait that opens at the same moment, blocks, a timeout, a cancel and kills |
| [prefix-send](prefix-send/README.md) | a series of sends by prefix paged by a key cursor: the bound on keys, waits that close, answers that get lost, the answer that says keys are left |
| [step-wait-send](step-wait-send/README.md) | an event sent to a pipeline step: the wait and its step, a crash and a cancel |
| [activation](activation/README.md) | a scheduled run from its due time to its start: the leader that releases it, a lost wake, a cancel, and the start window |
| [dependency-release](dependency-release/README.md) | which waiting run a finished job dependency may queue |
| [redisadapter](redisadapter/README.md) | a node's Redis subscription (resubscribe, ring drops, L1 flush) and the breaker in front of Redis commands |
| [ratelease](ratelease/README.md) | a rate limit window in Redis and the slices of it that API nodes lease and spend on their own |
| [streamauth](streamauth/README.md) | the API key behind an open worker stream: a token refresh against a revocation, a rotation and the key's expiry, with lost messages |
| [unsentcall](unsentcall/README.md) | a call that reached no worker: the bounded retry of the move of its run to waiting, against an outage, lost answers, the heartbeat, the reaper, a later claim, the open task it may leave behind and a shutdown |
| [gatewayroute](gatewayroute/README.md) | an engine that sends a run to a worker of another process through one row: re-routes, reconnects, cancels, lost notifications and kills |
| [gatewaydrain](gatewaydrain/README.md) | a gateway that stops for a deploy while an engine sends and a worker answers: what it gives back, the grace, the reconnect, and the order of the steps; and a worker that shuts down on its own |
| [workerresult](workerresult/README.md) | the answer of a worker against a requeue of its run, a reconnect to another gateway, the sweep of late answers and kills |
| [stoppedcalls](stoppedcalls/README.md) | the end of a wait for a worker's answer against an answer that comes at the same moment, what a worker that comes back is told about its calls, and the calls it lost in a restart |
| [workerslots](workerslots/README.md) | the slots of a worker over reconnects, in a process that dispatches to its workers itself |
| [gatewayslots](gatewayslots/README.md) | the slots of a worker over reconnects between gateways, with the count in its row that engines choose by |
| [connlease](connlease/README.md) | a worker stream renewing the connection slot it holds while Redis comes and goes |
| [streamquota](streamquota/README.md) | worker streams counted against the limit of their project and of their API key at once, across gateways and a Redis outage |
| [project-state](project-state/README.md) | the cached project state gate on several nodes: a suspension against reads in flight and lost invalidations |
| [revoke-barrier](revoke-barrier/README.md) | a revoked API key against its shared cache entry: the barrier write, its fallbacks, and what the handler answers |
| [key-hint](key-hint/README.md) | the guess about an API key's project that lets its quota be read with the key: a wrong guess never applies, and a revoked key is refused whatever the hint says |
| [lock-sessions](lock-sessions/README.md) | scheduler leader lock sessions against the background connection pool: no pool deadlock |
| [path-pools](path-pools/README.md) | the pools of API requests, triggers and timers: a full one stops only its own path, and no paths wait for each other |
| [route-setup](route-setup/README.md) | the first setup of a queue route against callers that hold a transaction and a small pool: no pool deadlock |
| [admission](admission/README.md) | the last free place of a project run quota, wanted by schedule fires and API triggers: one lock order for both |
| [cron-shards](cron-shards/README.md) | schedule fire workers that own disjoint projects: no quota overrun, no double fire, no waiting for another worker, no deadlock |
| [leader-failover](leader-failover/README.md) | a singleton loop on three engines, through a silent lock session and a rolling replace: the holder stops within a bound, a standby takes over within another, and two leaders make one run for each fire time |
| [tickerleader](tickerleader/README.md) | the queue ticker on the one engine that leads: a gap between two leaders hides no committed event from a claim, and two leaders never rotate the event tables twice in a period |
| [depwait](depwait/README.md) | runs held on job dependencies: the gate read, the release pass after a dependency ends, a crash between them, the window of the list, and the sweep that repairs all three |
| [pipelinerun](pipelinerun/README.md) | a pipeline run as a row of `runs`, with its step runs and its undo, against the tables of `internal/domain`: pause, failure policies, timeouts, retry, retention, the stalled-run pass, and who owns a large step output |
| [pipelinepause](pipelinepause/README.md) | the pause of a pipeline run against the claim, the wake, the budget release and the resume of a step's job run |
| [workflowcall](workflowcall/README.md) | the calls of a code-first workflow run: saved steps, the claim check, pause, cancel, crash loops, a pause request across a lost lease, and the cleanup run; checked against the engine and lifecycle branches |
| [workflowselect](workflowselect/README.md) | the winner of `step.select` and `step.race`, and the keys of the steps in their branches |
| [workflowwait](workflowwait/README.md) | the waits of a workflow run: sleeps, events, child runs, several at once and a select, against early events, timers of an old leader and crashes |
| [workflowwaitlocks](workflowwaitlocks/README.md) | the lock order of saves, opens of waits, events, wakes and cancels of workflow runs: no deadlock |
| [stepretry](stepretry/README.md) | the tries of one workflow step: the count, the delay, the window, lost replies and dead calls |
| [workflowall](workflowall/README.md) | `step.all`: its limit, `failFast`, and the outcome and results a replay must give again |
| [workflowkeys](workflowkeys/README.md) | the keys of steps in branches inside branches: counters for each branch, the counter of a group in the path, and labels that do not depend on the order |
| [workflowversion](workflowversion/README.md) | code that changes under a workflow run: the mismatch check, `step.patched`, a version that is gone or not registered, `hold`, and the replay of a dead letter; checked against the versions branch |
| [workflowrelease](workflowrelease/README.md) | the release of the workflow runs that `hold` paused: batches of their own transactions until one comes back short, several registrations at once, and a kill between batches |
| [workflowcleanup](workflowcleanup/README.md) | the cleanups of `step.defer`: the run that carries them out, its start after the last call, the order, kills, a failed cleanup and who hears of it; checked against the lifecycle branch |
| [workflowall-tools](workflowall-tools/README.md) | every step tool in one workflow run (defer, run with retries, event wait and its timeout, race, invoke, pause, cancel, deadline, code change, cleanup) under kills, lost replies, late saves, lost leases and repeated saves |
| [deadline](deadline/README.md) | the ends of a workflow run beside its own outcome: a cancel, the deadline and the start window, the saves of a call after them, and the deadline of a child run |
| [approval](approval/README.md) | one approval: people who decide at once, expiry, escalation, a cancel of its run, and the Record entry of its end |
| [bigvalue](bigvalue/README.md) | one value in object storage: its upload, the transactions of the owners that refer to it, the delete of each owner and two sweeps, with a kill between any two steps |
| [undo](undo/README.md) | the undo run of a pipeline run: its start, its order, steps that never answered, a cancel and a retry |
| [bundle-apply](bundle-apply/README.md) | a bundle applied to a project next to another apply, the single create, update and delete routes, and the promote or rollback of a deployment: the lock, the checksum of the diff, one transaction |
| [batch-create](batch-create/README.md) | concurrent batch and single job creates: the order of the inserts and limit locks, slug conflicts, deadlock victims, and jobs of one batch chained to each other |
| [bulk-item-locks](bulk-item-locks/README.md) | the locks bulk dead letter replays and bulk member assigns keep until they commit |
| [row-edit](row-edit/README.md) | edits that read a row, change a copy and write every setting back, beside other edits and direct changes of the row |
| [bulk-replay](bulk-replay/README.md) | concurrent bulk replays of pipeline runs and the run limit locks they hold until they commit |
| [bulk-kinds](bulk-kinds/README.md) | bulk cancels and bulk replays of runs of several kinds: the one order between the kinds, beside requests for one run |
| [subscription-cap](subscription-cap/README.md) | concurrent subscribes to the event sources of a project against the `subscriptions_per_source` limit |
| [auditedchange](auditedchange/README.md) | a pipeline approval and an automatic API key rotation against the audit event of each: a crash, an outage or a lost answer between the steps, and rotation passes that overlap |
| [auditgroup](auditgroup/README.md) | the group commit of worker lifecycle audit events: one transaction per batch, release after the commit, events held through an outage and a chain another writer holds, shutdown and crashes |
| [groupcommit](groupcommit/README.md) | calls that share one statement: one batch for each item, the turn passed on after a panic, an answer for every caller, and refusals and repeats of single items |
| [common](common/README.md) | not a model: the run, pipeline run, step run and journal step state machines and the failure-reason rule, every one taken from `internal/domain` |
| [db-admission](db-admission/README.md) | the API's admission slots per request class: a bounded line, grants, releases and the end of a wait |
| [cost-gate](cost-gate/README.md) | a job step behind a cost gate: the approval and the start of the job, a pause, a limit and a kill |
| [steptransition](steptransition/README.md) | one pipeline run: step transitions, timers, kills between transactions, retries and the dead letter |

## Running

Install the checker once (`npm install -g everystate@0.4.11`), then:

```sh
cd apps/strait
make specs                                    # every configuration: 13 minutes on 4 cores, up to 6 GB
scripts/check-specs.sh runs claim             # the configurations of these directories
everystate -config specs/runs/RunsBrokenUnfenced.cfg specs/runs/Runs.tla      # one of them
```

`everystate` prints the shortest list of steps that breaks a property.

## One run state machine

Every model that moves a run takes its move table from [common/RunFSM.tla](common/README.md) and
checks each step of its run state with `RunMovesLegal`. Two Go tests keep the table and the models
honest:

- `go test ./internal/domain/ -run TestSpecs` derives the table of each run kind from `internal/domain`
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

`scripts/check-specs.sh` enforces the last column. A first line `\* Breaks: <Promise>` in a `Broken`
configuration names the promise it has to break, and breaking another one fails the check.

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
- The pipeline run and step run tables and the failure-reason rule are linked to the Go code by
  the tests of [common](common/README.md). The job runs of a pipeline step are the states of
  [runs](runs/README.md).

## Reading a spec directory

Each directory under `specs/` is one model and holds the same files:

- One `<Name>.tla`, the model. `common/` holds the modules a model extends through a symlink in
  its own directory (`RunFSM.tla`, the step and pipeline state machines).
- `<Name>.cfg`, the code as it is, and `<Name>Broken.cfg`, a mutation that must fail. Both are
  required; `scripts/check-specs.sh` fails a directory without them.
- A `README.md` that says what the model covers and which code it stands for, lists its promises
  (the invariants and properties checked) and its configurations, maps each TLA+ action to a Go
  function or a SQL statement (the table "What each action stands for", or a table of the same
  kind), and says what the model leaves out. Headings differ a little between models.

To find the code behind a model, open its README and read the table that maps actions to code.
To find the model behind code, search `specs/*/README.md` for the function name; the `docscheck`
test above keeps those names real. The two Go tests above run in `go test ./...`. The model checker
runs through `make specs` and in the `specs` job of CI, which runs for the label `ci:specs` and on a full
run only. So run `make specs`, or add the label, before you merge a change to a model or to the code, SQL or
migration it describes.

A model says nothing about code that moved away from it. Where it matters, a test records what the real
code did and has the checker say whether the model allows it: see
[tracelog](../internal/testutil/tracelog/README.md), used for [step-wait-send](step-wait-send/README.md).

## Open findings

A `Finding` configuration is a promise the code does not keep. Each one is explained in its
directory's README; none is hidden by a weaker model.

| Configuration | What the code does not keep |
|---|---|
| [drain](drain/README.md) `DrainFindingSendWindow` | a cancel that commits between the executor's check and the request leaving is not seen |
| [logdrain](logdrain/README.md) `LogDrainFindingOutageGivesUpRuns` | a drain gives up on a lone run after repeated failed sends; the audit entry and the metric report it |
| [outbox](outbox/README.md) `OutboxFindingGivenUp`, `OutboxFindingRedisBestEffort`, `OutboxFindingStaleResend`, `OutboxFindingUnserializedProducers` | the relay's given-up events, Redis as best effort, a stalled relay's late resend, and producers whose `seq` is not serialized |
| [ratelease](ratelease/README.md) `RateLeaseFindingForgottenKey` | a node keeps a slice of a rate window until it asks again |
| [redisadapter](redisadapter/README.md) `RedisAdapterFindingLoadAcrossInvalidation` | a load that overlaps an invalidation stores the old value until the TTL |
| [usage-admit-order](usage-admit-order/README.md) `UsageAdmitOrderFinding` | two transactions that each admit runs on one usage limit more than once can wait for each other |

When you fix one, follow step 3 of "When you change modelled code".
