# domain

The shared package of types that every module speaks: projects, jobs, runs, pipelines, keys and
audit events, plus the rules that need no input or output: ids, state moves, schedule times,
size limits and errors. Almost every package under `internal/` imports it; it imports none of them.

## Interface

Job runs use `RunStateName` and `FailureReason`; the
[run lifecycle](../../docs/architecture/run-lifecycle.md) says who makes each move. Every
id is a UUIDv7 inside the server; `EncodeID` and `ParseID` write and read its public form at the edges, through
`internal/publicid` and `internal/rest`. Of the limits only `PlaceValue` has a caller: the store uses
it for large values. Step and action states, risk tier, the moves of a kind and the undo state have none yet: pipeline
runs become rows of `runs` next.

| Concern | Names |
|---|---|
| Public ids | `IDPrefix`, `EncodeID`, `ParseID`, `DecodeID`, `NewID`, `IDGenerator`, `IDTime`, `RetentionCutoffID` |
| Run states | `RunStateName`, `TransitionRun`, `CheckRunMove`, `NextRunStates`, `RunClaimHeld` and the state predicates |
| Run states by kind | `CheckRunMoveOf`, `TransitionRunOf`, `NextRunStatesOf`, `RunStatesOf`, `RunIndexState`. `CheckRunMove`, `TransitionRun` and `NextRunStates` are those of a job |
| The undo of a pipeline run | `UndoState`, `CheckUndoMove`, `CheckRunUndo`, `UndoState.IsOpen` |
| Failure reasons | `FailureReason`, `CheckRunFailureReason`, `CheckStepFailureReason`, `NeverRetry` |
| Retries (used by `api`, `worker` and `scheduler`) | `RetryPolicy`, `RetryPolicy.Next`, `FailedAttempt`, `RetryDecision`, `RetryBackoffPolicy`, `MaxRetryDelaySecs`, `Job.RetryRules`. `Next` reads no clock and draws no random number: the caller passes both, and a step can use it as a run does. |
| Declared errors (used by `dispatch`, `workers`, `worker` and `store`) | `DeclaredError`, `NewDeclaredError`, `ParseDeclaredError`, `ErrInvalidDeclaredError`. The constructors refuse what Postgres would not store. |
| The clock of a run | `ClockSample`, `JobRun.DatabaseTime`, `JobRun.TimeLeft`, `JobRun.PastDeadline`, `JobRun.AttemptDeadline` |
| Canceled calls | `ErrRunCanceled`, the cause of a call context ended by a cancel |
| Run tokens (used by `api`, `workers` and `worker`) | `RunTokenIssuer`, `RunTokenExpiry` |
| Job canaries | `CanaryBucket` |
| Webhook event types (used by `api`, `events` and `scheduler`) | `RunEventType`, `SubscribableWebhookEventTypes`, `SubscribedTo` (a named type or `*`) |
| Step and action states | `StepState`, `TransitionStep`, `ActionState`, `ActionMode`, `TransitionAction`, `CheckActionRunState` |
| An event read back (used by `store`) | `StoredEvent`: the `InboundEvent`, its key and sender, and each `EndedWait` |
| A run of any kind as a caller sees it (used by `store` and `access`) | `Run`, `RunTarget`, `RunCall` (what every kind but a pipeline run has), `RunPipeline` |
| Permissions of the v2 API | `Permissions`, `ValidPermission`, `ValidatePermissions`, `HasScope`, `BuiltInRolePermissions`, `CLIDefaultPermissions` |
| Run kind and risk tier | `RunKind`, `CheckRunDefinition`, `RiskTier` |
| What PostgreSQL stores (used by `worker`, `workflows` and `store`) | `CheckStorableJSON` (why a `jsonb` column would refuse a value), `StorableText` |
| Limits | `ParseTags`, `PlaceValue`, `CheckValueSize`, `MicroUSD`, `CheckRunMetadata` |
| Secrets | `SealedValue` (an envelope or a value that never prints), `SecretValue` |
| Project settings | `ProjectSettings`, `ProjectSettingsPatch`, `ProjectPreferences`, `WorkflowLimits`, `ValidateTimezone`, `ErrInvalidProjectSettings`, `ProjectReviveWindow`, `Connection`, `ConnectionState` |
| Checks of a saved definition (used by `api` and `bundle`) | `CheckSlug`, `MaxJobSlugLength`, `MaxSlugLength`, `ErrSlugCharacters`, `CheckTimezone`, `ErrTimezone`, `CheckJobCron`, `CheckPayloadSchema` (also for a result schema), `ErrPayloadSchema`. The messages leave out the field: the caller names it. |
| The graph of a pipeline's steps (used by `api`, `pipelines` and `bundle`) | `CheckStepGraph`, `StepGraphError`, `IsStepCircle`, `OrderByDependency` |
| What a definition gets when it does not say (used by `api` and `bundle`) | `NewJobDefaults`, `NewPipelineDefaults`, `NewPipelineStepDefaults`. The attempts and the timeout of a job come from the configuration of the server. |
| Schedules (used by `api`, `store` and `scheduler`) | `Schedule`, `ScheduleChange`, `CheckSchedule`, `CheckSchedulePayload`, `MaxSchedulesPerTarget`, `CheckCron`, `ParseCron`, `StandardCronParser`, `ErrCronExpression`, `ErrCronTimezone`, `CheckScheduleInterval`, `DefaultMinScheduleIntervalSecs`, `ErrScheduleTooFrequent`, `ExecutionWindowOpensAt`, `ErrWindowNeverOpens` |

Typed errors implement `TaggedError` (a unique tag, an `ErrorKind`, a JSON form that
`DecodeError` reads back): `InvalidIDError`, `UnknownValueError`, `InvalidTransitionError`,
`InvalidFailureReasonError`, `HeldActionRunStateError`, `RunDefinitionError`, `InvalidTagError`,
`PayloadTooLargeError`, `InvalidAmountError`, `InvalidMetadataError`, `RunNotFoundError` and
`UndecodableError`. `EndpointError`, `FieldError` and `ConfigError` carry no tag.

A transport maps `ErrorKind` to its own status codes; no error holds an HTTP status.

## Hides

The base32 layout of a public id, the move tables, and how the id generator stays ordered.

## Seams

`NewIDGenerator` takes the clock. There are no interfaces with adapters.

## Edges

Imports only the standard library, `google/uuid` and `robfig/cron`. It
imports no other package of this module.

## Data

None. It owns no table. Types with `Scan` and `Value` are written and read by `internal/store`.

## How it works

1. A public id is `<prefix>_<26 base32 characters>`. The database holds the bare UUID.
2. A state change goes through `TransitionRun`, `TransitionStep` or `TransitionAction`, which
   check the move and, for runs and steps, the failure reason that goes with it.
3. A refusal is a typed error that a caller finds with `errors.As`.

## Invariants and gotchas

- An id has one spelling. Upper case is rejected, not folded, so logs and caches agree.
- Only UUIDv7 and the nil UUID are accepted. The nil UUID is never generated. The review of a webhook URL has no row, so
  its id is a UUID of version 8 made from the project and the URL, which `whr` accepts too.
- A wrong prefix has `ErrorKindNotFound`, the same answer as a missing row.
- Ids increase within one process only. Do not order rows from two processes by id and expect
  commit order.
- `RetentionCutoffID` rounds down to the millisecond, so `id < cutoff` never removes a row that
  is newer than the instant given.
- `waiting` to `queued` exists so a snoozed run passes the concurrency limiter again.
- A final state is final for every kind. The undo of a pipeline run moves beside it, so a run whose undo
  `IsOpen` is still needed although its state is final.
- `RunIndexState` is a copy of the expression of `runs.index_state`; a store test compares them.
- `CanaryBucket` must keep returning the same number for a key: a change moves the keys of a
  running canary to the other version.
- A run is `waiting` while a live action is held. A held draft action does not hold its run,
  and no draft move leads to `running`.
- The zero `RiskTier` is unclassified, never `read`.
- An execution window is open in every minute its expression matches, read on the local wall
  clock: a skipped hour never opens it and a repeated hour opens it twice.
- Errors never repeat the input that caused them, which may hold a secret.
- `SealedValue` cannot be decoded, so the `[sealed]` placeholder is never stored as a secret.
- `RunState` is the key and value state a run keeps; the lifecycle state is `RunStateName`.
- `RunStateName` refuses to encode or store an unknown or empty value. A response or struct that
  may hold no state needs `omitempty` or a plain string.
- `FailureReasonNone` is the empty reason and is stored as `NULL`.

## Testing

Unit and fuzz tests, no fakes. Test names carry `DOM` and `RUNS` scenario ids.
`testdata/run_state_moves.md` is the written move table that `run_state_test.go` compares with
the code. `error_tags_test.go` parses the whole module to keep error tags unique.

## Changing it

A new run state or move changes `run_state.go`, `testdata/run_state_moves.md` and the state
list in `run_state_test.go`. A move of one kind changes `run_kind_state.go`. Both change `specs/common/RunFSM.tla`. A new public id needs a prefix in `ids.go`. A new tagged error
goes in `taggedErrors` so `DecodeError` can read it. New words go in the
[glossary](../../../../GLOSSARY.md).
