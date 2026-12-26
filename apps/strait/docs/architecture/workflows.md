# Code-first workflows

How a workflow run goes from a trigger to its end, across `internal/workflows`, the queue, the store, the
timers and the customer's code. Words come from the [glossary](../../../../GLOSSARY.md). Each part has its own
source of truth:

| Question | Read |
|---|---|
| The interface, data and gotchas of the module | [`internal/workflows`](../../internal/workflows/README.md) |
| The messages on the wire, limits and error codes | [`protocol/workflow/v1`](../../protocol/workflow/v1/README.md) |
| The customer side of a call | [`internal/workflowclient`](../../internal/workflowclient/README.md) |
| The states and moves of a run | [run lifecycle](run-lifecycle.md) |
| Approvals, and pipelines (the other kind of multi-step run) | [`internal/approvals`](../../internal/approvals/README.md), [`internal/pipelines`](../../internal/pipelines/README.md) |
| What a customer is promised | [the user docs](../../../docs/concepts/durable-workflows.mdx) |

## The idea

The customer's function runs on the customer's machine. Strait calls it, and the function saves the result of each
step before it goes on. When a call ends early, for any reason, Strait calls again with the saved steps, and the
function walks past them to the first step that is not saved. So a run survives a kill at any point, and a run
that waits costs rows only: no process, connection or slot is held for it.

## The things

| Thing | Where it lives |
|---|---|
| Run | a row of `runs` with kind `workflow`, pinned to one code version when it is created |
| Call | no table: one claim of the run. `runs.ready_generation` is its number, and the open `run_attempts` row is its lease |
| Step | a row of `workflow_run_steps`, keyed by run and step key |
| Wait | a row of `workflow_run_waits`, with a row of `timers` when it has a due time |
| Cleanup run | another row of `runs`, linked to its parent by `workflow_cleanups` |

## One run, end to end

1. **Register.** The customer's build registers its workflows under a code version, over the API
   (`workflows.Service.Register`) or from a connected worker (`internal/workers`), or a sync asks the endpoint for
   them (see Sync below).
2. **Trigger.** One transaction creates the run, its outbox event, its deadline timer and its ready event
   (`workflows.Service.Trigger`).
3. **Claim and call.** An engine claims the run like a job run and sends the call: a signed POST to the endpoint
   (`workflows.Engine.RunCall`), or a message on a worker's stream through the gateway.
4. **Save.** Each save is one statement that locks the open attempt, checks the claim, renews the lease and
   writes the steps (`workflows.Saver.Save`). Saves that arrive together share a statement.
5. **Wait.** Opening a wait is a transaction of its own (`store.Queries.OpenWorkflowWaits`). It looks for an event that
   came earlier in the run and takes the oldest, so an event that comes before its wait is not lost.
6. **End the call.** The outcome moves the run under its lock (`workflows.Engine.End`): to a final state, to
   `waiting`, to `paused`, or back to `queued` when the time budget ran out or a wait was met meanwhile.
7. **Wake.** The timer leader gives events, due times and ended child runs to the waits
   (`workflows.WaitTimers.FireTaken`), and queues the runs. Step 3 follows.
8. **Clean up.** The move that ends a run fires the database trigger `workflow_run_cleanup`. When the run
   registered cleanups, it creates the cleanup run, due once the last call is over. When the cleanup run ends with a
   cleanup undone, the same transaction writes the event `cleanup.failed` and a Record entry.

## Sync

`POST /v2/endpoints/sync` (`rest.endpointSyncAPI`) registers the code that is live at an endpoint, after the
customer's host deployed it, so CI needs no signing secret and the SDK no start-up call:

1. It resolves the environment by slug and the secret of the describe call: the `signing_secret` it was sent (which
   needs `secrets:write`), else the one Strait holds for the address in that environment
   (`store.Queries.ReadWorkflowEndpointSecret`), else 422 `signing_secret_required`.
2. It makes the describe call (`workflows.Service.Describe`) outside any transaction: through the guarded client of
   `internal/dispatch`, at most 15 seconds, at most 8 MiB of answer. A 401 or 403 is `describe_signature_invalid`,
   any other failure `endpoint_unreachable`, both 502; an answer that is not a registration is 422 `describe_invalid`.
   The route is therefore in `bypassRLSTxBuffer`, like the routes that test a customer's address.
3. In one transaction of the project (`inSyncTx`, the same as the request transaction) it registers the workflows
   with `Activate`, at the per-build URL when the answer has one, keeps an endpoint row for the address it called so
   the next sync finds the secret, creates or updates the jobs, with the settings their code sets, through the checks
   and the admission of the job routes, creates, updates or deletes the schedules made by code (their names start with
   `code:`), and lists the workflows the answer lacks. Any refusal rolls all of it back.

A sync that changes the address of a workflow or a job that has secrets needs `secrets:write`, as a registration
does. One that changes a schedule needs `schedules:write` and the permission to trigger its target. A host that gives a new per-build URL to each build therefore needs a key with `secrets:write` to sync.

## The rules that keep it correct

Each rule is checked by a model in [`specs/`](../../specs/README.md), and breaking it loses or repeats customer work.
Change the model first, then the code.

| Rule | Model |
|---|---|
| Only the claim that holds the run saves, and the first save of a step wins | `workflowcall` |
| The client goes on with the row the server answers, never with its own result | `workflowcall` |
| The end of a call looks at its waits again under the lock of the run | `workflowcall`, `workflowwait` |
| A pause of a running run is a request; the run is paused when its call ends | `workflowcall` |
| Locks are taken in one order: event keys, runs by id, attempts, waits, steps. No transaction locks a parent and its child | `workflowwaitlocks` |
| A step key holds its branch path, and each branch counts its own names | `workflowkeys` |
| The winner of a race or a select is saved before the code sees it | `workflowselect` |
| The server decides whether a failed step is tried again, and when | `stepretry` |
| A change of the code under a run is found before a new step runs | `workflowversion` |
| A cleanup run starts after the last call of its parent is over | `workflowcleanup` |
| The end of a cleanup run that left a cleanup undone, its event and its Record entry are one transaction | `workflowcleanup` |
| A child run never outlives the deadline of its parent | `deadline` |

A call that saved a step uses no attempt of the run. Only calls in a row that saved nothing count toward `max_attempts`.
A workflow without a retry policy has 3, and 10 while its app cannot be reached (`decider.emptyLimit`): no connection, a
connection that broke before the answer, or a 502 or 503 of a proxy. The count is one count, so a call that fails in the
app's code after 3 calls that did not reach it ends the run.

## What is not built

- Invoking a pipeline from a workflow: refused with `unsupported_step_type`.
- Steps of type `action` and `approval`: the protocol reserves the types, and the server answers `unsupported_step_type`.
- A worker stream transport in `internal/workflowclient`, the reference client in Go. The SDK for users is the
  TypeScript package `@strait/ts`.

## Where a change goes

| Change | Also change |
|---|---|
| A field, key or signature on the wire | a new protocol version: schemas, vectors, `internal/workflows` and `internal/workflowclient` |
| How a call ends, or a new move | `specs/workflowcall`, the run state table in `internal/domain`, [run lifecycle](run-lifecycle.md) |
| A new kind of wait | `specs/workflowwait` and `specs/workflowwaitlocks`, the timer kinds in `internal/store` |
| A new kill point | `internal/crashpoint`, a test in `internal/crash`, and its shard in `.github/crash-shards.json` |
