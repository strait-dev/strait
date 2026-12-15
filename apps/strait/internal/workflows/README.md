# workflows

Workflows runs code-first workflows: it calls the code of a run, saves the steps the code reports, and ends
each call by moving the run. A call has no table of its own: it is one claim of the run, whose number is the
run's `ready_generation` and whose lease is the open `run_attempts` row. The design proofs are the models
`workflowcall` and `groupcommit` in `specs/`, and the wire is protocol 1.0 in `protocol/workflow/v1`.

## Interface

- `NewEngine(db, EngineConfig) (*Engine, error)` and `Engine.RunCall(ctx, runID, claim)`: make one call over
  HTTP of a run the caller claimed, and end it. A run whose claim moved on is left alone.
- `Engine.End(ctx, scope, run, CallEnd)`: end a call from its outcome, refusal or failure under the lock of
  the run. A worker's outcome is to end its call with it; the gateway does not send it yet.
- `NewSaver(db) *Saver`, `Saver.Save(ctx, Caller, *SaveRequest)` and `Saver.ReadSteps`: the save and the
  journal read of a call. `Saver.SaveStreamSteps` is the same save for a `StepSave` on a worker stream.
- `NewStepRoutes(StepStore, tokenKey) *StepRoutes`: the HTTP handlers `Save` and `Read` of `POST` and
  `GET /sdk/v1/runs/{runID}/steps`, which `api` mounts (`Server.SetWorkflowStepRoutes`). They check the
  protocol header, read the caller from the bearer run token and refuse a token of another run.
- `SignCallToken`, `ParseCallToken` and `CallToken.Caller()`: the run token of a call. It is a run token as
  every SDK route reads it, with the project, environment and step limit of the run.
- `NewCallRequest`, `ReadAnswer`, `ParseOutcome`, `ParseRefusal`: the signed call and its answer.
- `CheckLimits` and `Durations`: the depth and input limits, and the budget and timeout of a call.
- `ProtocolError` and the `Code*` constants: the error document of the protocol and its HTTP status.

## Hides

The journal statement and its group commit, the step key, the retry of a failed step, how an outcome maps to a
move of the run, and the count of calls that failed without saving a step.

## Seams

- `CallStore` and `SaveStore` are the store methods the engine and the saver use. `*store.Queries` meets both.
- `EngineConfig.Client` replaces the SSRF-guarded client of `dispatch` in tests. A client without a transport of
  its own is refused.

## Edges

Imports `dispatch` (the guarded HTTP client), `store`, `domain`, `crypto`, `groupcommit` and the worker protocol
types. Imported by `cmd/strait` (wiring), and through interfaces of their own by `api` (`WorkflowStepRoutes`),
`worker` (`WorkflowCaller`) and `workers` (`StepSaver`).

## Data

- `workflow_run_steps` (migration 990001): one row per step of a run, keyed by `(run_id, step_key)`, partitioned
  by run id. Results are `json`, not `jsonb`, so a call gets the bytes the first save sent.
- `run_attempts.saved_steps`, `pause_requested` and `waits_resolved` (migration 990001): what the next save of a
  call learns, and whether a claim made progress.
- Reads `runs`, `workflows`, `workflow_versions` and `workflow_endpoints`; moves runs through the run state
  table of `store`.

## How it works

1. A trigger sends the ready event of the run with it (`queue.AnnounceWorkflowRunInTx`), the claim of the
   HTTP runs takes it with its kind, and the executor calls `RunCall`. The engine reads the run and the first megabyte of
   its journal, signs the body with the endpoint secret (and the previous one during a rotation), and POSTs it
   with a run token valid for the timeout plus a minute.
2. The code saves steps with that token. A save is checked, then joins a group: one statement locks the open
   attempt rows in run id order, checks the claim, project, environment and, on a stream, the worker task,
   checks `met` and the step limit, renews the lease, and writes the rows. The first save of a step wins; only
   the next try of a `running` step changes a row. Each save gets the rows as they are.
3. The answer of the call is an outcome or a refusal. `EndWorkflowCall` locks the run, and the decider picks the
   move from the outcome and the state under the lock (rules 3 to 5 of `specs/workflowcall`).

## Invariants and gotchas

- A save is taken only from the claim that made the call, with the token of that run, inside its project and
  environment. The statement is the fence: the token only names who asks.
- A move of a run to waiting or paused gives its open attempt the new claim number, so a late save of the old
  call is refused (`run_sql.go`, `run_attempt_close`). Ending the run closes the attempt in the same statement.
- A refusal of one save is an answer of that save, never an error of the statement, so one bad save does not
  fail the group (`specs/groupcommit`, rule 1). If the group's statement fails, each caller saves alone.
- Only a call that saved nothing counts toward `max_attempts`. A call that saved goes on with the same attempt.
- A fresh row comes back without its result: the client has what it sent.
- Journal pages are in step key order, which is what their cursor is.
- Results in object storage (`result_ref`) are refused for now; the call sends an inline limit of 256 KiB.
  Wait step types answer `unsupported_step_type`.

## Testing

Unit tests cover the checks, the outcomes, the decider, the retry policy, the call token and the signed call
against `protocol/workflow/v1/testdata/vectors/signatures.json`. `internal/store/workflow_journal_integration_test.go`
(`-tags integration`) covers the save statement, the tenant fence, the claim raise on waiting and the close of
the attempt, and `internal/queue/pgque_workflow_integration_test.go` the ready event and the claim. Each records
its runs with `internal/testutil/tracelog/wftrace` and checks them against `specs/workflowcall` with
`everystate conform`, which runs when everystate is installed.

## Changing it

A change of a field, a key or a signature is a new protocol version (`protocol/workflow/v1/README.md`). A change
of how a call ends is a change of `specs/workflowcall`: run `make specs`. A new import needs
`internal/depguardcheck`.
