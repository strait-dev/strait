# Step transitions and timers

A model of one pipeline run shaped as a diamond: a job step, then a sleep and an event wait with a
timeout, then a job step that needs both. It covers finishing a step, starting its children,
firing a timer, process kills between transactions, and the retry of a failing transition into
the dead letter.

## Promise

An event never ends a wait recorded in another environment than the one the pipeline whose step emitted it sits in. A wait
recorded in no environment is ended only by a step in no environment.
Each child starts exactly once, a step never runs before its dependencies finished, a step's
outcome and a timer's effect are applied exactly once, and a kill or a failure delays a pipeline
run but never leaves it stuck.

## Run it

From `apps/strait`:

```sh
npx everystate -workers auto specs/steptransition/StepTransition.tla                                                      # passes
npx everystate -workers auto -config specs/steptransition/StepTransitionBroken.cfg specs/steptransition/StepTransition.tla # must fail
```

## What each action stands for

| Action | Code |
|---|---|
| `FinishJob` | the terminal write of a job run (`internal/worker`, `internal/api`, `internal/scheduler`), committed before the pipeline callback runs. |
| `EventArrives(e)` | an `event_emit_key` step of a pipeline in environment `e` ends and its event is delivered: `StepCallback.emitEvent` (`internal/pipelines`) stores the event with the environment in the transition of that step, and `TimerDriver.matchEvents` ends the waits that match it and advances their pipelines in one transaction. The wait is recorded in the constant WaitEnv, the environment of its pipeline's jobs when it was created (`PipelineEngine.waitEnvironment`, and `Server.runWaitEnvironment` for a wait of a job run). `noenv` stands for a pipeline that spans environments, runs no job, or runs a job in none. |
| `Callback` | `StepCallback.OnJobRunTerminal` and `OnEventReceived` (`internal/pipelines`): one transaction that locks the pipeline run, writes the step's outcome, counts it on its dependents and starts the ready ones. `OnJobRunsTerminal` records the steps of many job runs in one transaction, each step as this action does; [handoffbatch](../handoffbatch/README.md) models the batches. |
| `FailCallback` | that transaction rolls back and `StepCallback` records a `step_advance` timer for the step. |
| `FireWake` | the timer driver (`internal/pipelines`) fires a `sleep`, `event_timeout` or `approval_expiry` row: delete, outcome and transition in one transaction. |
| `FireAdvance` | the timer driver fires a `step_advance` row: the transition again, from the rows as they are now. |
| `FailTimer` | a timer's transaction rolls back: the row gets one more attempt and a later due time, or becomes a `pipeline_dead_letters` row. |
| `Sweep` | the reaper's repair pass: a step with an outcome no transition counted gets a `step_advance` timer. A job run that ended unreported is reported again at once, and a failure of that report records the timer. The statement that ends a job run also writes that timer (`runStepAdvanceEffect`), which is the same repair reached in `StepAdvanceGrace` instead of the sweep's grace. |
| `Replay` | `POST /v1/pipeline-dead-letters/{id}/replay`: the dead letter becomes a due timer again. |
| `CrashAll` | the environment: a killed process forgets the callbacks it had not committed. |
| `StartHalfway` | only the broken model: starting a child in a statement of its own. |

## What the guards are for

Each constant turns one guard off, and each configuration below must fail:

| Configuration | Constant | Without the guard |
|---|---|---|
| `StepTransitionBroken.cfg` | `CountOnce` | the callback and the repair both count one parent, and the join starts before its other parent finished (`DependenciesFirst`). |
| `StepTransitionBrokenSplit.cfg` | `AtomicTransition` | a kill between finishing a step and starting its child loses the child (`EventuallyDone`). |
| `StepTransitionBrokenWake.cfg` | `GuardedWake` | a timeout overwrites the outcome of a wait that already ended (`OutcomeWrittenOnce`). |
| `StepTransitionBrokenNoSweep.cfg` | `SweepRepairs` | a kill between a job run's end and its callback leaves the step running for good (`EventuallyDone`). |
| `StepTransitionBrokenEnv.cfg` | `EnvScoped` | an event emitted in one environment ends a wait in another (`EventStaysInEnvironment`). |
| `StepTransitionBrokenNoEnv.cfg` | `EnvScoped`, wait in `noenv` | an event emitted in an environment ends a wait recorded in none (`EventStaysInEnvironment`). |

`StepTransitionNoEnv.cfg` is `StepTransition.cfg` with the wait recorded in `noenv`: it must pass, and shows that only a step in `noenv` ends that wait.

## Bounds and limits

`StepTransition.cfg`: 2 retries before the dead letter (the code allows 10), 3 failing
transactions, 2 kills (24,747 distinct states). The model has one pipeline run, so it says
nothing about lock order between runs. An emitter is one of two environments or `noenv`, and the constant WaitEnv is the environment recorded on the wait. The model does not
say how an environment is derived from the jobs: a pipeline whose jobs span environments, or that runs no job, is `noenv`. It does not model step conditions, parallelism limits,
failure policies, sub-pipelines, backoff delays or timer due times: a due timer may fire at any
later point. An `advanced` flag on the step row is the only thing that keeps `CountOnce`.
