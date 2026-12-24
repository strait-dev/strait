# Strait SDKs

The words of the SDKs customers use to run their code on Strait. Every SDK uses them, whatever its language. A word that
is also in the [glossary of the server](../../../../GLOSSARY.md) means the same there. Words of one language only are in
the repository of that SDK.

## Work

**Job**:
A named piece of customer code that Strait calls, through an HTTP endpoint or a worker.
_Avoid_: Task, function

**Workflow**:
A customer's durable function, written as `step.*` calls, whose steps Strait saves so it survives crashes and waits.
_Avoid_: Flow, DAG, pipeline

**Pipeline**:
A fixed graph of steps, defined as config, that Strait runs.
_Avoid_: Workflow, DAG

**Step**:
One named piece of work in a workflow, or one node of a pipeline.
_Avoid_: Task, activity

**Run**:
One execution of a job, a pipeline or a workflow, from start to finish.
_Avoid_: Execution, job run, workflow run

**Attempt**:
One try at a run. A retry is a new attempt of the same run.
_Avoid_: Try, execution

**Replay**:
A new run, linked to one that ended, with the same input.
_Avoid_: Retry, rerun, retrace

**Child run**:
A run that another run started. It is canceled with its parent.
_Avoid_: Subrun, nested run

**Event**:
Something that happened, sent to Strait once under an event key, that runs may wait for.
_Avoid_: Signal, message, webhook

**Event key**:
The text that joins an event with the waits for it, such as `order.o_1.approved`.
_Avoid_: Topic, channel, event name

**Schedule**:
A repeating time rule that starts runs.
_Avoid_: Cron, timer

**Queue**:
A named line that queued runs of a job stand in; a worker says which queues it takes runs from.
_Avoid_: Topic, pool

## Definitions

**Definition**:
A job, a workflow, an event, a tool or a declared error as written in code, with the types of what goes in and out.
_Avoid_: Config, target, declaration

**App**:
Every job, workflow and event of one service, as one value.
_Avoid_: Project (that is the space in Strait), registry, bundle

**Slug**:
The name by which Strait knows a job or a workflow, unique in its project. It never changes while runs are open.
_Avoid_: Id, name (that is the title for people)

**Input**:
What a caller gives a job, a workflow or a tool.
_Avoid_: Payload (that belongs to an event), arguments, params

**Output**:
What a run, a step or a tool ends with.
_Avoid_: Return value, response, result (that is an output or an error)

**Payload**:
What an event carries.
_Avoid_: Input, body, data

**Retry policy**:
How often a failed attempt or step is tried again, and how long to wait between tries.
_Avoid_: Backoff (that is one part of it)

**Setting**:
What the code says about how Strait runs a job or a workflow, such as its retry policy, timeouts, limits and schedules.
One that the code leaves out is kept as it is in Strait.
_Avoid_: Config, policy (alone)

**Attempt timeout**:
How long one attempt of a job may take. The run timeout counts every attempt and the waits between them.
_Avoid_: Timeout (alone), job timeout

**Debounce window**:
How long Strait waits for a newer trigger of a job before it runs the last one.
_Avoid_: Throttle, delay

**Batch**:
The triggers of a job that Strait collects into one run, whose handler gets a list of inputs.
_Avoid_: Bulk trigger (that starts many runs), group

**Concurrency limit**:
How many runs of a job go at once, in total or for one concurrency key.
_Avoid_: Parallelism, rate limit

**Rate limit**:
How many runs of a job start in a window of time.
_Avoid_: Throttle, concurrency limit

## Starting and following runs

**Trigger**:
To start a run from outside of a run.
_Avoid_: Enqueue, dispatch, event trigger (that is a rule in Strait)

**Invoke**:
To start a child run from a workflow and wait for its output.
_Avoid_: Call, trigger

**Spawn**:
To start a child run from a job, without a wait for it.
_Avoid_: Trigger, invoke, fork

**Run handle**:
One run in the hands of a caller, to wait for its output, follow it, cancel it or replay it.
_Avoid_: Run (alone, for the handle), promise, future

**Buffered trigger**:
A trigger that Strait took and that has no run yet, because its job debounces or batches.
_Avoid_: Waiting trigger, pending run, delayed run

**Continue as new**:
To start the next run of a job from inside its run, with another input. The first run ends when its code returns, not before.
_Avoid_: Continue (that is a call outcome), restart, replay

## Where code runs

**HTTP endpoint**:
A customer URL that Strait calls to run a job or a workflow; with an SDK, the handler `serve` makes.
_Avoid_: Webhook, function, route handler

**Host**:
The platform or framework an HTTP endpoint runs on, such as Vercel, Cloudflare Workers, AWS Lambda or Express.
_Avoid_: Provider, platform adapter

**Worker**:
A long-running customer process that holds a connection to Strait and runs jobs and workflows.
_Avoid_: Runner, agent, Cloudflare Worker (that is a host)

**Gateway**:
Strait's side of a worker's connection.
_Avoid_: Server (alone), broker

**Endpoint signing secret**:
The secret Strait signs each call to an HTTP endpoint with, and the SDK checks.
_Avoid_: Webhook secret, API key

**Code version**:
One build of a customer's code, as registered with Strait. A run stays on the code version it started on.
_Avoid_: Release, deployment, workflow version

**Registration**:
The SDK telling Strait which jobs, workflows and tools a code version serves, where, and with which settings.
_Avoid_: Sync (there Strait asks the endpoint), deploy

**Dry run**:
A registration that reads and compares and writes nothing, to show what a real one would change.
_Avoid_: Preview, plan, test run

## Inside a workflow

**Call**:
One visit of Strait to a workflow's code: it retraces the saved steps, runs new ones, and ends with one call outcome.
_Avoid_: Invocation, attempt, tick

**Call outcome**:
How a call ended: completed, failed, waiting, continue, step failed, or code changed.
_Avoid_: Status, result

**Retrace**:
A call going through saved steps and taking their results without running them.
_Avoid_: Replay, re-execution

**Deploy check**:
A retrace of every open workflow run on new code, before that code is deployed. It starts no step.
_Avoid_: Dry run, simulation

**Step journal**:
The saved steps of one workflow run.
_Avoid_: History, event log

**Step save**:
The moment Strait accepts a step's result into the step journal; after it the step never runs again in that run.
_Avoid_: Checkpoint, commit

**Step key**:
The identity of a step in its run: its branch path, its name, and a counter for a repeated name.
_Avoid_: Step id, index

**Branch path**:
Where a step sits inside the parallel parts (`all`, `race`, `select`) of a workflow.
_Avoid_: Thread, fiber

**Wait**:
Something a workflow run needs before it can go on: a time, an event or a child run. A job has no waits.
_Avoid_: Signal, block

**Time budget**:
How long one call may start new steps before it hands the run back.
_Avoid_: Timeout

**Call timeout**:
How long one call may take before Strait ends it. The run goes on with another call.
_Avoid_: Run timeout, time budget

**Run timeout**:
How long a whole run may take, its waits included, before it ends.
_Avoid_: Call timeout

**Attempt deadline**:
When the current attempt of a job must have ended. The context of a job has it as `deadline`. The next attempt has a new one.
_Avoid_: Run deadline

**Run deadline**:
When the whole run must have ended, its retries and waits included.
_Avoid_: Attempt deadline

**Patch marker**:
A named point in workflow code that lets new runs take new code while old runs keep their old path.
_Avoid_: Migration, version check

**Cleanup step**:
A step registered with `step.defer` that runs when the run ends, whatever the outcome.
_Avoid_: Finalizer, undo

**Declared error**:
A failure that customer code gave a type and a retry choice; the docs call it a typed error.
_Avoid_: Expected error, business error

**Large value**:
A payload or result kept in object storage, with a reference in its place.
_Avoid_: Blob, attachment

## Inside a job

**Run token**:
The token a run's code uses to call the run API; it lives as long as the attempt.
_Avoid_: API key, session

**Run data**:
Keys and values that a run's code saves while it runs.
_Avoid_: Run state, memory

**Job memory**:
Keys and values a job keeps across its runs.
_Avoid_: Run data, cache

**Checkpoint**:
A job's own saved progress, so a later attempt can resume from it.
_Avoid_: Step save, snapshot

**Saved output**:
A named value a run saves while it runs, beside the output it ends with.
_Avoid_: Output (alone), artifact, result

**Typed tool**:
A tool defined in code with a schema for its input, served by a worker.
_Avoid_: Function tool, SDK tool

## Using the SDK

**Coding agent**:
An AI assistant that writes a customer's code with an SDK; the main reader of its types and docs.
_Avoid_: Agent (alone: in Strait an agent is something Strait runs), copilot, bot

**Browser route**:
The route of a customer's server that the hooks of a page call. It holds the API key and decides who may do what.
_Avoid_: Proxy, token endpoint

**Test engine**:
An in-memory Strait that runs a workflow, a job, a tool or a worker by the same rules as the server.
_Avoid_: Mock, test client, simulator
