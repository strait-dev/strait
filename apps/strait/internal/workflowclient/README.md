# workflowclient

The Go client of code-first workflows, protocol 1.0: the customer side of a call. It checks a signed call from
Strait, runs the workflow code with its journal, saves each step through the step routes, and answers with the
outcome. It is not part of the server: no server package imports it. The tests of this module and the shared
vectors of `protocol/workflow/v1` drive it, and it is the reference the TypeScript SDK is checked against.

## Interface

- `NewHandler(Options) *Handler`: serve(). `Handler.ServeHTTP` checks a call in the order of the protocol,
  section 2, and refuses it before any customer code runs: a bad or stale signature, a call it cannot read, a
  protocol it does not speak, a workflow it does not serve, a code version it is not, and a claim it saw before.
  A refusal carries one of the `Refusal*` codes. `Options.Secrets` holds the current and the previous signing
  secret during a rotation; a handler without one refuses every call. `Options.API` is the only address the client
  talks to: it never takes an address from a call. Without `Options.HTTPClient` the handler talks to it through
  a transport of its own that keeps `Options.Concurrency` connections (default 64), one for each request it
  expects at once.
- The describe call: a signed call with `X-Strait-Call: describe` and a `dsc_` run id gets the `Description` of
  the handler, `Options.Describe` or by default its workflows by slug and no jobs. A describe flag and a run id
  that disagree are refused `invalid_call`, after the signature. `HeaderCall`, `CallDescribe` and
  `DescribeRunPrefix` name the parts.
- `Execute(ctx, call, workflow, env, received) *Outcome`: runs one call of a `Workflow` and returns its outcome.
  `budget_ms` and `timeout_ms` count from `received`. A step that is in the journal returns its saved result and
  does not run again.
- `Context`: what a `Workflow` calls. `Run`, `Sleep`, `SleepUntil`, `WaitForEvent`, `Invoke`, `Patched`, `Defer`,
  `All`, `Race` and `Select` are the step types of the protocol; `Items`, `FailFast`, `Concurrency` and
  `WithRetry` shape them. An `All` of no items returns an empty list with no save; a race of none is refused.
  `Concurrency` below 1 is refused `strait.invalid_step` before anything runs.
- `Transport` is how a call reaches Strait. `HTTPTransport` uses the routes under `/v2/sdk/runs/{run_id}` with the
  run token of the call, and never logs the token.
- `Key(branch, name, counter)` is the step key, the same as the server's.
- `Error` is the error of a step that failed for good; `Step` names it, and `ChildRunID` the child of a failed
  invoke.

## Hides

The order of the checks of a call, the memory of claims already served, how a save is sent again after a lost
answer, the reading of more journal pages, the counters of branches, and how a panic in a step becomes a failed try.

## Seams

- `Transport`: `HTTPTransport` and the fake Strait of the tests. Real. The protocol also names a worker stream, which
  this client does not have.
- `Options.Now` and `Env.Now`: the clock of the signature window and of the budget.

## Edges

Imports `crypto` (the signature of a call, as the server signs it) and the standard library, and the tick module
for its tasks. Imported by no server package; the tests of `workflows`, the crash harness and the load tests use it.

## Data

None. It reads the journal a call carries and the pages the step routes return.

## How it works

1. `Handler.ServeHTTP` reads the call, checks its signature against each secret and its time against a window of
   300 seconds either way, and keeps the claim so a replay of the same call is refused. A describe call is answered
   here with the description, and runs no workflow.
2. `Execute` runs the workflow. Each step looks for its key in the journal: a saved result is returned, a step that
   is not there runs and is saved before the code goes on.
3. A save that gets no answer is sent again, the same bytes, until the timeout of the call. A refusal of a save
   ends the call.
4. The call ends with an outcome: completed, failed, waiting, or continue when the budget runs out.

## Invariants and gotchas

- No customer code runs for a refused call, and a refused call writes nothing.
- A step key depends on the branch, the name and the counter of the step, never on the order branches end in.
- A save sent again is the same bytes, so the server sees one save.
- Results above the inline limit of the call go to object storage through `Transport.Upload`, and are read back
  with their size and hash checked.

## Testing

Unit tests only, against a fake Strait over HTTP (`fake_strait_test.go`). The serve tests prove the DISP and SEC
rows of the call checks; the flow tests replay the shared flows of `protocol/workflow/v1/testdata/vectors`
(`flows.json`, WFL-231), and the vector tests read the step keys, signatures, error codes and limits of the
protocol, so the client and the server cannot drift apart.

## Changing it

A change of the wire changes the protocol (`protocol/workflow/v1/README.md`), its JSON schemas and vectors, the
server in `internal/workflows`, and the TypeScript SDK. A new import needs `internal/depguardcheck`.
