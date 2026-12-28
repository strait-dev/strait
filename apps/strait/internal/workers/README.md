# workers

The gRPC worker plane: the server that holds connected customer workers' streams, sends them
runs, and records what they answer, and the sender with which an engine reaches a stream of another
process. A `gateway` process serves the streams, or an `all` process beside the
[API](../rest/README.md); the executor in `internal/worker` reaches both through `internal/dispatch`.
A `gateway` has no executor: engines own the runs and send through it.

## Interface

- `Server` (`NewServer`, `Serve`, `GracefulStop`): `WorkerService.StreamTasks`, one
  bidirectional stream per worker. `Serve` returns once its context has ended and the [drain](#the-drain) is
  over. The messages are defined in
  [worker.proto](../../proto/worker/v1/worker.proto).
- `WorkerDispatcher`: picks a worker from the `ConnectionRegistry`, sends the assignment and
  returns the worker's answer as a `workertask.Result`. `CompleteWorkerTask` closes the
  assignment once the run holds it. `ErrNoWorkerForQueue` leaves the run queued, and so does
  `ErrNoWorkerForJob`, which says that the queue has workers but none that runs the job.
- `Sender`: the same for workers of other processes. `Send` writes a task row, tells the gateway of
  the worker and waits for the answer in the row; `Run` watches every row it waits for.
  `ErrWorkerLost` ends the attempt: a worker was sent the call. `ErrCallNotSent` costs none: no worker got it.
  See [sending a task to another process](#sending-a-task-to-another-process).
- `WithGateway`: the option that makes a `Server` deliver the tasks engines address to it.
  `NewGatewayID` names it, anew in every process.
- `LocalFirst`: the dispatcher of an `all` process. It sends to its own streams, and through a `Sender`
  when none of them takes the run.
- `WorkflowDispatch` on each of the three: the call of a workflow run, sent as the `workflow_call` of its assignment
  only to a worker that listed the workflow in the code version of the run (`Route.Workflow`,
  `Route.CodeVersion`; the rows carry `workers.code_version` and `workers.workflow_slugs`). It takes the
  reservation, task row, wait and cancel of a job's call. The gateway signs a call token in place of a run
  token. A worker that registered with `reads_signed_calls` gets the call as a `signed_call` when the scope of its API
  key has a secret (`signed_call.go`). A `workflow_outcome` of a result is stored as the outcome document of an HTTP call
  (`taskAnswer.judgeWorkflow`), which the workflow engine reads with `workflows.ParseOutcome`.
- `LiveWorkers`: the workers of every gateway, read from the database. It is the `Selector` of a
  `Sender` and tells the executor which queues to claim from. See
  [the choice of a worker](#the-choice-of-a-worker).
- `WorkerRunResultFinalizer`: owns the run's move for a result that arrives with no dispatcher
  waiting for it. It gets the task, whose claim and attempt say which claim of the run the worker answered. Wire it with `SetRunResultFinalizer`: the worker plane has no run state
  machine of its own, so until then `RecoverLateResults` finalizes the stored result.
- `RecoverLateResults`: one pass that finalizes the stored results nobody applied to their run. It closes
  every one, also when the run has moved on, has ended or is gone.
- `ConnectionLimit`: the connect-time gate on streams, by project and by API key, and the message limit of
  each stream. A nil value admits every worker, and a connected stream is never evicted to make room.
- `ReadyRunEnqueuer`: emits the ready event for a run that recovery put back in `queued`.

## Hides

Which streams are connected and how one is picked, how heartbeats, log lines, acknowledgements and audit events are
batched, how a result finds the dispatch that waits for it, and the protocol messages themselves:
a dispatch gets a `workertask.Result`.

## Seams

Each is real, with one adapter in the server and fakes in tests: `ConnectionLimit` (`usage.ConnectionLimiter`), `WorkerRunResultFinalizer`
(the executor), `ReadyRunEnqueuer` (the queue), `Selector` (`LiveWorkers`) and `SecretDecryptor` (the encryptor
`cmd/strait` builds).

## Edges

Imports `apikeycache`, `cache`, `config`, `crypto`, `dispatch/workertask`, `crashpoint`, `domain`, `groupcommit`,
`publicid`, `pubsub`, `ratelimit`, `store`, `telemetry` and `wake` (the channel names). Imported by `dispatch` and `cmd/strait`. The generated protocol types in
[proto/workerv1](proto/workerv1/README.md) are open to every package. [protocol](protocol/README.md) holds the
protocol's versions, limits, message rules, state table and error codes. The written spec with its examples is
[protocol/worker/v1](../../protocol/worker/v1/README.md).

## Data

Owns `workers` (one row per worker id, with its stream lease) and `worker_tasks` (one row per
assignment, with the result it got). The SQL is in `internal/store`. It reads the run, the job and the
API key, and appends to the Record.

## How it works

1. **Connect.** `StreamTasks` authenticates the API key, takes a connection reservation, waits for the
   registration, reads the key again, checks the protocol version, signs a connection token, adds the stream
   to the `ConnectionRegistry`, writes the worker row with its stream lease and settles the results the worker reports from an
   earlier stream. Only then does it answer with the ack and `connected`.
2. **Deliver.** `WorkerDispatch` takes a slot on the least loaded stream of the run's queue whose worker
   runs the job, stores the assignment and queues it on the stream's send buffer. The assignments of runs
   claimed together share one statement. One send loop writes the buffer to the worker.
3. **Answer.** `streamLimitInterceptor` delays a log line or tool message over the stream's limit. The
   receive loop checks each message against its bounds. A result is stored with its
   assignment, then goes to the dispatch that waits for it, or to the `WorkerRunResultFinalizer` when
   none does.
4. **End.** A stream ends when the worker leaves, its key is revoked or expires, its connection token ends
   with no refresh, an operator disconnects it, it breaks a bound, or the process drains. Cleanup requeues its open assignments and marks the worker offline. The run of a workflow call is requeued by the same statement under rule 5 of
   `specs/workflowcall`: a call whose claim saved a step goes back on the same attempt, and only an empty call
   spends one (`store.RequeueOpenWorkerTasks`).
5. **Sweep.** Every node closes its silent streams and recovers the assignments of workers that no live
   node holds. One `engine` or `all` process at a time finalizes the late results.

## Sending a task to another process

The contract between the engine that claimed a run and the gateway that holds the worker's stream. The
engine keeps the attempt and owns every move of the run; the gateway only sends and reports. The
`worker_tasks` row is the whole conversation, and every step below is one statement that checks the row.
[specs/gatewayroute](../../specs/gatewayroute/README.md) is the model.

An `all` process is an engine for the workers of every `gateway`, and hands its own workers their runs in
memory. It writes no `gateway_id`, so no other process sends to its workers: several `all` processes behind one
load balancer each run the jobs of the workers connected to them.

**Columns of `workers`.** The registration writes `queues`, `job_slugs` (empty: every job, one empty slug
alone: none) and `slots_total`, which the liveness flush writes again when `credits` change it.
`slots_carried` is how many slots calls of earlier streams hold; the registration and the liveness flush write
it, and engines offer no call for these slots. `gateway_id` is the gateway that delivers for the worker, null
when none does. A gateway writes it when it registers a worker, and clears it on a disconnect only while it
still holds its own name. `registration_id` names the stream that wrote the row, in every process that holds
streams, and is null once that stream has ended. `api_key_id` names the API key that owns the live stream: a
registration under the same worker id with a different key is refused while the row is live or holds an open
task, and the liveness flush fills the identity of a row that has none.

The liveness flush writes the rows of all workers of the process, of every project, in one statement. The names
a worker registers with are checked for control characters first (`validateRegisteredText`), its host name and
SDK version are cleaned of them (`cleanRegisteredDescription`), and a statement the
database refuses for a value is written again in halves, so that one row never stops the leases of the others.

**Columns of `worker_tasks`.**

| Column | Written by | Meaning |
|---|---|---|
| `gateway_id` | engine | the gateway the row is addressed to |
| `engine_id` | engine | the engine that waits; null when the engine held the stream itself |
| `call` | engine | `domain.WorkerCall`: what the assignment needs and the run and job rows do not say, and the claim of the run the task was given for. It holds no secret and no token. On an attempt after the first it holds what the one before left (`CallResume`), which is the customer's data, as the result in this row is. A row may have none |
| `delivered_at` | gateway | the gateway claimed the row and will send it or decline it. The index of what a gateway has to do names it, so a claim writes every index once and the acknowledgement and the answer write none |
| `declined_at` | gateway | the row was claimed and not sent |
| `cancel_requested_at` | engine | the worker has to be told to stop; the gateway clears it |

**Notifications.** The engine listens on `EngineChannel(engineID)`, a gateway on
`GatewayChannel(gatewayID)`, each on a direct connection. The payload is empty. A notification goes out
after the commit, coalesced by `wake.Nodes`, and may be lost: an engine looks at its rows every second,
a gateway every 500 ms (`deliveryPollInterval`).

**Steps.**

1. **Claim.** The engine claims runs of the queues with a free slot on a worker that a gateway delivers to,
   and of each no more than those workers have open slots (`WorkerQueueAvailability.Free`).
2. **Route.** It [picks a worker](#the-choice-of-a-worker) and writes the row with status `assigned`. Runs
   claimed together are routed with one read and one write, or with none when the workers were read just now.
3. **Take.** One loop of the gateway (`delivery`) claims its rows with `ClaimGatewayTasks`, which stamps
   `delivered_at`. It never returns a row of a worker whose `gateway_id` is another one. `assignmentSigner`
   builds and signs the message from the claimed row, and the registry queues it on the stream and takes a
   slot in one step. So a worker gets its tasks one at a time, in the order of their rows.
4. **Decline.** A claimed task that was not sent (no free slot, a full send queue, a closed stream) goes
   through `DeclineGatewayTasks`, and the engines it returns are notified. Never decline a task that may have
   reached the worker: the engine gives it to another one. A claim whose answer was lost is found with
   `ListClaimedGatewayTasks` and declined the same way.
5. **Answer.** The gateway stores the result with `RecordWorkerAnswer`, gives the slot back,
   notifies the engine and moves no run. A result from a worker that is at another gateway now is refused and
   dropped. So is one for a closed row, except the first answer to a call that was ended when its run was
   canceled or ended otherwise: `RecordLateWorkerAnswer` stores it, and `RecoverLateResults` of an engine
   settles it within `WORKER_HEARTBEAT_TIMEOUT` and one interval of the sweep.
6. **Cancel.** An engine that stops waiting closes the row, unless it holds an answer: then it takes that as
   the result of the call. If the row was claimed it sets `cancel_requested_at`, addresses the row to the
   gateway the worker is at now and notifies it. The gateway reads `ListGatewayCancels`, tells the worker and
   calls `FinishGatewayCancels`. A worker that does not read its stream is told later, and its cancels do not
   hold up those of other workers. The worker gets a fixed reason, because the engine's is not in the row.
7. **Reconnect.** When a worker registers, the gateway declines the tasks still queued on the stream it
   replaces. `TakeOverWorkerTasks` then closes each claimed task of the worker that is not in its
   `in_flight_tasks`, and declines the unclaimed ones addressed to the gateway it left. Without that the
   lease is alive again and the engine waits until the attempt times out. A worker that cannot be recorded
   in the database is refused, because no engine could find it. One that is refused declines the tasks that were
   queued for it, as the end of a stream does.
8. **End of a stream.** `EndWorkerStream` clears `gateway_id`, marks the worker offline and closes its
   claimed tasks, only while the row still names this gateway and this registration (`registration_id`). The
   newest registration owns the worker: the liveness flush of the gateway it left finds another name in the row
   and closes the old stream there. See [two streams of one worker](#two-streams-of-one-worker).

**When the worker goes away.** A worker is there while `workers.stream_lease_expires_at` is in the
future and its status is not `offline`. The engine acts on what it reads:

| Row | Worker | Engine |
|---|---|---|
| not claimed | lease ended, or 5 s passed | takes the row back and offers the call to another worker |
| not claimed | at another gateway | takes the row back and may pick the same worker |
| declined | any | offers the call to another worker |
| claimed | lease ended | closes the row and ends the attempt with `ErrWorkerLost` |
| closed with no answer | any | ends the attempt with `ErrWorkerLost` |

An attempt is offered to at most four workers (`maxReroutes`). When all refused it, when none is left to
offer it to after a refusal, or when the database did not take the task, `send` returns `ErrCallNotSent`: the
run waits one second out of the queue and spends no attempt. The engine tries to write that wait for 10
seconds while the database does not answer, with the heartbeat of the run registered (`waitUnsent`,
[specs/unsentcall](../../specs/unsentcall/README.md)). An outage that outlasts those tries, or an engine that
stops meanwhile, leaves the run to the recovery of lost runs, which spends an attempt. When there was no worker at all the run goes
back to the queue at once, with the same tries, so that a worker that connects gets it without a wait. When the database does not even say
whether the task was sent, the attempt is spent, because a worker may have the call. A gateway's own
recovery (the disconnect requeue, the stale sweep) leaves rows with an `engine_id` alone, unless the
attempt of the row has had no heartbeat for a lease and a half: then its engine is dead. The row of an
attempt that is over is closed too, so that it does not hold a slot of its worker for ever.

**Slots.** The gateway counts them, and an engine's count of open tasks is only its guess, so a worker gets no
more than its slots however many engines choose it. A task takes a
slot when it is queued on the stream and gives it back when the worker answers it or is told to stop.
The slots a worker says are taken when it connects, without those of tasks it reports, come back with the
answers to calls the gateway does not know. They are in `slots_carried` until then. A reported task that is
still open counts as an open task instead: the take-over of the tasks takes it out of `slots_carried` in the
same statement, so an engine never counts it twice.

A call that was canceled or ran out of time gives its slot back at once, but its code may go on in the worker. The
free slots of a heartbeat say so. What the worker has taken beyond the calls the gateway knows is `held`
(`heartbeatSlots`): these slots get no call, and `slots_carried` in the row includes them for the engines. A
heartbeat only takes slots away, and a later one gives them back. A 0 counts from a
worker that sends `sent_at`, as protocol 1.0 has it, or that named a free slot before. From another one it may be a field
that is not set, and holds nothing. Between the cancel and the next heartbeat a call can still go to
a worker whose slot is held.

### Two streams of one worker

A worker often connects again before its old stream is cleaned up. Two things keep the old one from touching
the new one, its row or its calls:

- **An order in the process** (`takeTurn`). A registration, from its entry in the registry to its row, and the end of
  a stream of the same worker exclude each other. So do a registration and the decline of what a stream never sent
  (`declineUnsent`), or the registration would close those calls as lost. The end first waits for a liveness flush
  under way, which can take seconds, and a registration does not wait for that: it takes over the calls as at any
  reconnect, and the old stream has nothing left to write (`beginEnd`).
- **The registration in the row** (`registration_id`), for a stream in another process. Two `all` processes both write
  no `gateway_id`, so in a restart the name of the gateway does not tell them apart. The old process then
  requeues nothing, and each dispatch that still waits gives its call back if it is not answered in 30 s and the
  worker did not come back with it. A write whose answer was lost may be stored, and one of an older stream may
  come late, so a stream remembers the names of those it replaced (`names`): the flush renews a row with any of
  them and writes its own.

A call that came over an earlier stream can be ended by the settlement of the registration, by its answer and, in an
`all` process, by its dispatch. Each gives the slot back through the registry, which knows the calls the worker
reported as running and credits each once (`dropCarried`, `answered`, `giveBack`). So the late answer to a call the
worker did not report frees no slot. When it reports more calls than it has slots taken, it is still stopping some
whose slot another call has, and the first of them to end free none. A gateway passes on no cancel while a
registration settles (`claiming`), and an `all` process sends one to the stream the worker has when the dispatch
ends.

### The choice of a worker

A run goes to the worker of its project, environment, queue and job with the most free slots, at random among
equals. An engine knows its own open tasks at every moment and those of other engines from the database, where
they cost a count for each worker. So `LiveWorkers` keeps the fleet in memory and reads two things:

- **The whole fleet**, with the open tasks of other engines and the carried slots (`ListRoutableWorkers`), when an engine polls or
  routes and the last reading is older than 100 us for each worker in it: at least 200 ms, 1 s for 10,000
  workers, at most 5 s. The share of the database it takes is small and does not grow with the fleet until the 5 s
  are reached, at 50,000 workers. This is per engine.
- **The rows of the chosen workers** (`ConfirmWorkerChoices`), when what is known of them is older than 200 ms.
  One statement confirms the runs that are routed together, by key, so a batch costs what its runs cost. A
  choice is dropped when the worker has left, drains, moved out of the route or lost more slots to others.

What follows from it:

- "Most free slots" is by a reading as old as the above, with the engine's own tasks as of now. The chosen
  worker had no less room than that within the last 200 ms. After three wrong choices one free slot is enough.
- A worker that connects gets its first run after the next reading of the fleet, and so does a slot that another
  engine's task leaves. A slot that the engine's own task leaves is used at once.
- An engine never says that no worker is left by a reading older than 200 ms. The run waits for the next one.
- A decline (`Forget`) makes every choice after it be confirmed.

## The drain

What a process that holds streams does when it is told to stop. The order is the contract of
[specs/gatewaydrain](../../specs/gatewaydrain/README.md), which says what goes wrong without each step. The
code is in `drain.go`.

1. Readiness and the gRPC health check refuse, the listener closes, and no worker registers
   (`ERROR_CODE_DRAINING`, which sends it to another gateway).
2. No queued task is sent any more.
3. The rows of the workers say `draining`, so engines choose others.
4. Only then are the tasks that were not sent given back. `DeclineUnclaimedGatewayTasks` gives back the rows
   nobody claimed, also those that an engine writes later in the drain.
5. Each worker gets a `DrainNotice` with the time that is left.
6. Calls go on, for `WORKER_DRAIN_TIMEOUT` at most: answers are stored and cancels are passed on. A stream with
   nothing left to do is closed by the gateway with `ERROR_CODE_DRAINING`, whether or not the worker understood
   the notice.
7. At the end of the grace every stream that is left is ended. An answer the worker has sent by then is still
   stored. What is open after that is closed as lost, and the runs are tried again with the same key.
8. The gRPC server is stopped by force only after every handler has returned.

A gateway whose workers are idle stops in under a second. The worst case is longer than the grace: up to 5 s to
read what the workers have sent, up to 25 s more to store it while the database is away, and 2 s to close the
connections. Give the platform's kill timeout that room.

An `all` process does the same with its own streams while its executor drains. A run whose assignment was not sent
looks for a worker of a `gateway`, or goes back to the queue, and spends no attempt.

**A worker that shuts down** sends a `DrainRequest`. First the hand-off of its stream takes no assignment any more,
for a dispatch of this process and for a task an engine addressed to the gateway alike. Then the send loop answers
with `DrainConfirmed`, and after that the worker's row says `draining` and its queued tasks are given back. The send
loop is the only one that writes to the stream, so every assignment it sent is before the confirmation. Each request
is answered, also on a stream that drains already or was replaced; two that come together get one answer. The calls
the worker has go on, and it ends the stream itself when they are done. It becomes active again when it registers anew.

## Invariants and gotchas

- **A worker's workflows are registered as the API registers them** (`workflow_register.go`): one store
  registration, a refused workflow taken out and the rest registered again. A new workflow whose slug is not one
  segment of a path is refused this way (`store.ErrWorkflowSlug`). A `WorkflowDefinition` may name
  `version_gone_policy`; only a key with workflows:write changes it, and each `WorkflowRegistered` answer names
  the policy the workflow has afterwards.
- `NewServer` refuses a nil publisher, and refuses to start when TLS is configured and cannot
  load, so API keys never cross in plain text by accident.
- A worker authenticates with an API key that has the `workers:connect` scope. Every statement
  of the session runs under the key's project, and a result for another project's run is
  refused.
- Every key that cannot connect a worker gets the same answer, also one that is alive and lacks the scope.
  The reason is in the log only.
- The API key decides whether a stream lives. The connection token is an extra proof on top of it: a refresh
  reads the key from the database and not from the auth cache, and no token opens a stream. One goroutine per
  stream owns the end of the key, the end of the token and the refreshes
  ([specs/streamauth](../../specs/streamauth/README.md)).
- A stream closes when its token ends (`connectionTokenTTL`, 5 minutes after the key was last read). So a
  revocation lost without a trace ends the stream then, and a database that stays away for longer than the
  worker's retries ends it too, with a code the worker reconnects on.
- A worker states its protocol version first, and nothing is registered for one the gateway refuses. The
  version is in `workers.protocol_version`, which the worker list of the API returns.
- A run id is prefixed (`run_...`) in every message to a worker, and read in both forms.
- A worker ID belongs to one API key and one environment while its worker is connected, in the grace of a stream
  that ended, or has open tasks. Once the worker is offline the ID is free, so a worker that stopped comes back
  with a rotated key at once.
- A stream replaced by a reconnect under the same worker ID closes with `ERROR_CODE_WORKER_ID_IN_USE`, never
  as a revoked key.
- A refusal goes through `refuse` in `refusal.go`, so the worker gets an `ErrorDetail` to act on. A refused
  field is named, and its value is not repeated. A refused message on an open stream is dropped and answered
  with the same detail (`workerStreamGuard.refuse`); a result so refused leaves its run as it was.
- `interceptors_limits.go` is the only place that enforces the stream and message limits; the registry counts
  nothing. A stream over a limit gets `ERROR_CODE_QUOTA_EXCEEDED`, and one whose limit cannot be checked
  `ERROR_CODE_UNAVAILABLE`.
- The streams of a gateway that was killed stay counted until their places run out, at most 20 s. The
  workers that reconnect count a second time meanwhile, so an API key or a project with more than half
  of its limit on that gateway gets the rest back only then: a refused worker is told to try again after
  10 s. The gateway renews the places of its streams itself, so this is shorter than the lease of a
  worker's row, which waits for heartbeats.
- A message check reads no database and no Redis: the limit comes with the reservation and is an atomic
  load.
- The message limit delays reads, so nothing is lost and the stream stays open. A stream is in order, so a
  heartbeat or result sent behind a flood of log lines waits for what the stream has already taken in,
  about 110 KB: measured at 200 lines a second, 13 s for empty lines and under 1 s for lines of 1 KB. A much
  lower limit can hold a heartbeat for longer than the stream lease.
- Messages that limit does not count share a guard of 2,000 a second per stream, which also delays.
- A store outage during authentication answers a retryable status and does not count against
  the caller's failure block.
- Recovery enqueues exactly the runs its requeue statement returned, never a list read before
  it.
- The registry is process memory. An `all` process hands its own workers a task in memory and writes its
  row claimed already: reading the row back would cost two statements for each run and tell it nothing.
- A gateway trusts nothing from before its start: its id is new, so no row names it until a worker connects.
- `credits` change the total of a stream (`setCredits`) and leave the slots of its calls taken, so the free slots are
  below zero while a worker runs more calls than it now asks for. An engine in another process may offer a call until the
  next liveness flush. The gateway declines it, which costs no attempt.
- A worker that registers with `no_jobs` is kept as one that lists a single empty slug (`noJob`), which no job has.
- A worker that lists `job_slugs` gets only runs of those jobs. A run whose job no connected worker of the
  queue runs waits two seconds out of the queue, and spends no attempt.
- A task row never holds a signing secret or a run token. `call` says whether the job signs its calls, and
  a gateway that finds no secret for such a job refuses the task rather than send it unsigned.
- The secret of a workflow call is read at each send, so a new, rotated or deleted one works at once. A gateway reads
  it one time for the calls of a batch. A secret that was not read sends nothing and spends no attempt, and one that
  does not decrypt fails the attempt: neither is ever sent unsigned.
- The scope of that secret is the one of the worker's API key and not the one of the run, because a worker whose key
  has no environment serves runs of each and holds one secret.
- A stream's disconnect cleanup waits for the message handler that is running, so a result sent
  just before a close is not requeued over.
- Results are handled beside the receive loop of their stream, up to 1,024 of a node (`maxResultsBeside`) that
  hold 64 MiB (`maxResultBytesBeside`), and by the loop itself over that. Everything else a worker sends for a
  run waits for that run's result, and the stream's cleanup waits for all of them. A result waits for the
  queued log lines of its own run only.
- Results that a dispatch waits for are a group commit (`answerRecorder`): those that arrive while a statement
  runs share the next one, a statement for each project on the scope of that project, and a dispatch gets its
  answer only after the commit. The statement waits for no lock. A result whose task is locked, or whose value the
  database refuses, is found by dividing the batch and stored alone. At most 4 results of a node
  (`maxSoloResultWrites`) are stored alone at a time, and so are those no dispatch waits for.
- A dispatch that waits for room in a full send queue ends with the stream, as one that waits for an answer
  does. Its run was sent to no worker, so it ends with `ErrCallNotSent` and spends no attempt, unless the cleanup
  of the stream requeued the run first (`ErrWorkerTaskRequeued`).
- A log line of a run this node did not dispatch is looked up on the receive loop, for at most a second
  (`logLookupTimeout`). A lookup that fails drops the line and the ones like it for 10 seconds
  (`logLookupPause`), so a database that is away does not keep the worker's heartbeats from being read.
- An acknowledgement is a hint: it moves the row to `accepted`, and nothing waits for it. The receive loop only
  notes it in `taskAcks`, whose loop writes what 100 ms brought (`ackFlushInterval`) in one statement per
  project, on the scope of that project. A result
  that arrives first takes the acknowledgement along and stores `accepted_at` with its own write. A crash loses
  what was not written, and so does a node that holds 16,384 of them (`maxPendingAcks`).
- The wire has two vocabularies for how a call ended: the status of a `TaskResult` says `success` where that of
  an `InFlightTask` says `completed`. `resultStatus` and `inFlightStatus` read each into a
  `workertask.Status`, and `judgeReport` makes a `taskAnswer` of it. Nothing behind them reads a status as text or
  changes the message of the worker.
- A result moves the run only while the claim of its task holds it. The attempt does not say that: a run that
  was paused and resumed is on the same attempt under a new claim. A worker that sends `claim_generation` back
  is checked when the result is stored, and every move checks the claim of the row
  ([specs/workerresult](../../specs/workerresult/README.md)).
- An output over 1 MiB, a malformed `output_ref`, and an `output_ref` next to an output are refused in `refused_output.go`: the result is stored with the
  status `workertask.StatusRefused`, which ends the run without a retry, and the worker gets an `error` message.
  The receive limit is twice the output limit, so that such a result arrives instead of closing the stream.
  Every message without an output keeps its own limit of 1 MiB.
- A well formed `output_ref` gets the status `workertask.StatusReference`, and the row keeps the reference as its output
  (`taskAnswer.refer`). Only the server gives that status. The plane does not know whether the value exists: the engine takes
  it before it ends the run. A run with a large payload is sent with `payload_ref` in place of `payload_json`, and the
  signature covers the JSON of the reference.
- A worker that gives `FAILURE_REASON_NON_RETRYABLE` with a failed call gets the same status
  (`failure_reason.go`), in a result and in its registration. The row keeps the status, so an engine and the
  sweep end the run as `non_retryable` without reading the protocol. An unknown reason is none, and a reason on a
  success has no effect.
- A failed call with a `declared_error` gets the status `workertask.StatusDeclared`, and the row keeps the error as
  its output (`taskAnswer.declare`). Only the server gives that status: a worker that sends it has failed. An error that
  cannot be read is dropped and the failure reason decides.
- An assignment carries the deadline of its call and the trace context of its run. No other run metadata is sent.
- Each message a worker sends has a span (`workerMessageSpans`) except heartbeats, credits and log lines, which come too
  often. A message about a run is in the trace of the assignment, which the gateway keeps in memory while the run is
  on the stream; a run that another gateway sent gets a trace of its own. The connect span ends when the
  worker is registered, not when its stream ends.
- An assignment over the send limit is refused the same way before it is queued, because sending it would end
  the stream on every attempt. The send limit fits the largest payload a trigger accepts, as `jsonb` writes it.
- A worker that closes its side gets the status `OK` once its results are stored, and `Unavailable` when the
  last one could not be.
- A worker's result that the database does not take is tried again for up to 25 s, which holds up only
  its own stream. If that does not help, the stream closes with `Unavailable`
  (disconnect reason `result_not_stored`) and its open assignments stay open: the worker has 30 s to
  reconnect and report the result in `in_flight_tasks`, then each waiting dispatch requeues its own,
  except a call the worker came back with and still runs.
- An answer sent to a node as it dies is lost, and the worker does not know. The sweep of any node
  gives up an open assignment whose attempt has had no heartbeat for a lease and a half, also when the
  worker is connected again: the half is the worker's time to report the result itself.
- A result PostgreSQL cannot store (a NUL character, text that is not UTF-8) fails the attempt at once, as
  an output that is not JSON does. The stored error is a fixed text, and a permanent failure stays one.
- A result no dispatch waits for is stored with its assignment before the finalizer runs, so the
  sweep takes it over when the finalizer fails. That holds for a late answer too, the one to a call that was
  ended first (`keepLateAnswer`). The executor keeps it beside its attempt when the run was canceled or timed
  out, and writes a `worker_result_ignored` event for any other run. The row of such a call goes from `failed`
  back to `result_received`, and is closed again with the answer in it.
- An answer that is dropped gets an `error` message with `ERROR_CODE_STALE_ASSIGNMENT` (`tellStale`), and a call
  that a registration reports as running and that is not open gets a `cancel_task` after `connected`
  (`stopClosedCalls`). Both have one text for every reason, so a worker cannot learn whether a call of another
  worker or project exists. A new reason to drop an answer has to use them too.
- What a message does depends on the state of its stream, and one table says it: `protocol.OnWorkerMessage`. The first
  message, the receive loop (`workerStreamGuard.admit`) and the hand-off of an assignment (`streamHandoff.claim`) ask
  it. A new message needs a row there, in the [written spec](../../protocol/worker/v1/README.md) and in an example.
- A drain never uses `endDelivery` or `lose` of the hand-off: those say that the worker is gone, and a cancel would then
  be finished without telling the worker.
- The end of a stream waits for a claim pass that is under way (`endStream`). Without that, a task the pass has claimed
  and not yet declined is closed as one the worker lost, and the run pays an attempt for a call nobody got.
- A worker that closes its connection right after it sends an answer may lose the answer. It should wait for the
  gateway to end the stream, or for the stream's end after its own `CloseSend`.
- A panic in a goroutine of a stream closes that stream with `Internal` (disconnect reason
  `panic`), so no stream goes on without its revocation or expiry listener. Other streams go on.
- Each stream owns its goroutines through a `tick.Scope` of its own (`streamLoops`), and the server those of one
  stop through `serverLoops`. Neither scope ends with the context of its loops, because tick starts nothing in a
  scope that has ended: the receive loop stores an answer it reads after the end of its stream on a new goroutine,
  and a shutdown may begin before the server has started. A loop gets the context that stops it from its caller.
- `BenchmarkIdleWorkerStream` measures the goroutines and the memory of one idle stream. A gateway holds 10,000.
- A node records liveness for all its streams in one batch per interval. The stored lease counts
  from the heartbeat, not from the batch, and on the clock of the database, so a gateway whose clock is wrong
  gives its workers the same lease as any other ([specs/workerliveness](../../specs/workerliveness/README.md)).
- A worker lifecycle audit event is committed before its stream counts as connected
  ([specs/auditgroup](../../specs/auditgroup/README.md)). While the database is away the stream goes on
  and the event waits in memory, in order, for at most `auditGroupQueue` events. An event that is lost
  (refused by the Record, left when the shutdown budget is over, or without room in an outage) is logged
  whole and counted in `strait_audit_events_dropped_total`, like one of the API.
- A stream that is refused leaves no `worker.connected` event, and a `worker.disconnected` one only when
  it replaced a connected stream of the same worker.
- A `step_save` is handed to the `StepSaver` of `WithStepSaver` with the worker, project and environment of
  the stream's registration, never of the message, and its `StepSaveReply` is queued on the same stream. The
  save statement checks the assignment against `worker_tasks` of this worker. The save runs beside the
  receive loop (`startStepSave`), at most 8 at once for a stream and 32 for the node; a save that finds no
  room is answered `rate_limited` with `retry_after_ms` and nothing is written. A `TaskResult` waits for the
  saves of its run that are being written, for at most 10 seconds. A reply that does not fit the send queue
  is dropped: the worker sends the save again and gets the saved rows.
- `tool_catalog` is part of the protocol, and nothing handles it: a registered worker may send it, and it is ignored
  and counted with the log lines. A message this build does not know is refused, and a stream that keeps sending one
  closes.
- `sent_at` and `logged_at` win over the number fields of a heartbeat and a log line.

## Testing

Unit tests over fakes, and integration tests (`-tags integration`) against Postgres and Redis. The routing of a
workflow call to the worker of its code version is recorded for `specs/gatewayroute` and checked by
`TestConform_WorkflowRoute_DISP008`.
The crash harness drives the stream from a fake worker (`crash.WorkerClient`). `TestGatewayLoad` in
`test/loadtest` holds 10,000 workers on one gateway ([numbers](../../docs/perf/gateway.md)). The scenario ID
prefixes are `WRK` and, for the messages, `PROTO`.

## Changing it

The protocol is a contract with deployed SDKs: see [proto/workerv1](proto/workerv1/README.md). A new protocol
version needs its sessions in [conformance](conformance/README.md), under `conformance/sessions/<version>/`,
before the suite passes. A change to the
order of connect, deliver, answer or cleanup changes the models in [specs](../../specs/README.md) first. A
change to what `WorkerDispatch` returns changes `WorkerTarget` in `internal/dispatch` and the worker-mode
path of `internal/worker`.
