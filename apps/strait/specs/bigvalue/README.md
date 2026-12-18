# Large values in object storage

A payload or a result over 256 KB lives in object storage. The model follows one value from the reservation to the
delete: the upload, the transaction of each owner that takes it, the delete of an owner, and sweeps that overlap, with a
kill, a pause or a lost answer between any two steps. The code is [internal/bigvalue](../../internal/bigvalue/README.md)
and `internal/store/bigvalue.go`.

## Promises

| Property | Meaning |
|---|---|
| `ReferenceHasItsObject` | An owner never refers to an object that is missing or holds the bytes of another value |
| `ReadableHasItsObject` | A row that says `stored` or `used` has its object |
| `InvokeInputHasItsObject` | The input an open invoke holds for its child is there until the child starts and takes it, however late the start |
| `EveryObjectIsKnown` | Every object has a row, so nobody has to list the bucket |
| `NoOrphanForEver` | An object without an owner goes away for good, also when its bytes arrive late |

## What each action stands for

| Action | Code |
|---|---|
| `Reserve` | `Values.reserve`, `store.ReserveBigValue`: the row is committed before the first byte is sent |
| `Land` | object storage stores the bytes, also for a process that is dead, and perhaps once more |
| `UploadEnds` | `big_values.upload_ends_at` passes |
| `MarkStored` | `Values.markStored` |
| `Take` | `store.TakeBigValues`, in the transaction that writes the reference: `Values.Use`, `store.TakeRunResult`, `attachRunPayload` (also for a workflow run: `store.attachWorkflowPayload` in `store.TriggerWorkflow`, whose input over the inline limit the API uploaded for the run before the transaction, `serveLargeWorkflowTrigger`), and `store.SaveWorkflowStepsTakingValues`, the transaction that saves a step whose `result_ref` names a value its run uploaded (the run is the owner; a value it cannot take saves nothing, `value_missing`) |
| `DeleteOwner` | `releaseBigValues` in the statement that deletes runs, `store.ReleaseBigValues`, `purgeBigValues`, and for the steps of a pipeline run `deleteStepsOfPipelineRunsSQL` and `releaseStepsOfPipelineSQL` |
| `Lapse` | `big_values.sweep_after` passes |
| `SweepRead`, `SweepClaim` | `store.ClaimDueBigValues`: the read without a lock, then the lock and the look for owners |
| `SweepRemove` | `Objects.Delete` |
| `SweepForget` | `Values.forget` |
| `PutCrash`, `SweepCrash` | the process dies, or loses the answer |
| `TagDeletes` | a lifecycle rule of the bucket; only in a Broken configuration |
| `Take` and `TakeLater` of a step of a pipeline | `store.TakeEachBigValue`: in `store.ResolveStepRuns`, the transaction that ends a step takes its output from the run that uploaded it, and in `store.CreatePipelineRunBootstrap` the transaction of a retry takes it from the step of the old run. `TakeLater` is a transaction after that and is only in a Broken configuration. Which rows take the value, and when each goes, is in [pipelinerun](../pipelinerun/README.md) |
| `OpenInvoke` | `store.OpenWorkflowWaits` for an invoke whose `input_ref` names a value the parent uploaded: `workflowOpenPlan.takeInvokeInputs` takes every such value for the parent, all or none, before the wait is written with the reference in its `invoke` column (a value it cannot take refuses the save, `value_missing`). With the constant TakeAtOpen FALSE the wait holds the reference alone |
| `StartChild` | `store.StartWorkflowChildAdmitted`, from the timer of the wait: with the parent locked, the insert of the child takes the value from the parent (`insertJobChild` through `InsertRun` and `attachRunPayload`, `insertWorkflowChild` through `attachWorkflowPayload`) |
| `Take` of a `CopyOwners` owner | `store.takeWorkflowOutput` in `store.EndWorkflowCall`, the transaction that writes `runs.result_ref` from the `output_ref` of a workflow call, and `store.takeWaitResults` in `store.ResolveWorkflowWaits`, the transaction that writes the `result_ref` of a child into the journal row of its parent: both call `TakeBigValues` (TakeOnCopy). Also the SQL function `workflow_run_cleanup` (migration 000117), which writes the `payload_ref` of a workflow run into the cleanup run it creates, with a row of `big_value_refs` for it. With TakeOnCopy false, as the code was, the key is written into `copies` and no row of `big_value_refs` |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `BigValue.cfg` | the rules: 1 value, 2 owners, 2 sweeps, 2 kills | hold, 1,677 states |
| `BigValueTwoValues.cfg` | the rules: 2 values, 2 owners, 1 sweep, 1 kill | hold, 13,689 states |
| `BigValueBroken.cfg` | the sweep looks for owners before it has the lock | breaks `ReferenceHasItsObject` |
| `BigValueBrokenOneOwner.cfg` | the sweep does not look for other owners | breaks `ReferenceHasItsObject` |
| `BigValueBrokenBlindTake.cfg` | an owner takes a value in any state | breaks `ReferenceHasItsObject` |
| `BigValueBrokenStepKey.cfg` | the key is the one of the step | breaks `ReferenceHasItsObject` |
| `BigValueBrokenTag.cfg` | a lifecycle rule deletes by age | breaks `ReferenceHasItsObject` |
| `BigValueBrokenRowFirst.cfg` | the row says `stored` before the object is | breaks `ReadableHasItsObject` |
| `BigValueBrokenNoReservation.cfg` | no row before the upload | breaks `EveryObjectIsKnown` |
| `BigValueBrokenLateUpload.cfg` | a delete does not wait for the end of the upload | breaks `EveryObjectIsKnown` |
| `BigValueBrokenNoSweep.cfg` | the sweep stops | breaks `NoOrphanForEver` |
| `BigValueCopy.cfg` | the code: owner 2 copies a reference and takes the value (`TakeOnCopy`); `TestConform_EndWorkflowCall_OutputTakesItsValue`, `TestConform_ResolveWorkflowWaits_ChildResultTakesItsValue` and `TestConform_SaveWorkflowSteps_ResultRefTakesItsValue` conform to it | hold |
| `BigValueBrokenCopy.cfg` | owner 2 copies a reference as the code did before the fix | breaks `ReferenceHasItsObject`: the sweep finds no owner and deletes the object the copy names. The cleanup run of a workflow run did this with its input before migration 000117 |
| `BigValueStep.cfg` | a step of a pipeline with a large output: owner 1 is the job run, owner 2 the step, owner 3 the step of a retry | hold, 3,880 states |
| `BigValueBrokenStepLate.cfg` | the step ends with the key, and takes the value in a later transaction | breaks `ReferenceHasItsObject` |
| `BigValueBrokenRetryShares.cfg` | the step of a retry gets the key and does not take the value | breaks `ReferenceHasItsObject` |
| `BigValueInvoke.cfg` | the code: owner 1 opens an invoke with the input it uploaded and takes it, owner 2 is the child that takes it at its start, owner 3 a copy owner (the cleanup run of owner 1); 1 value, 2 sweeps, 2 kills. `TestConform_WFL006_InvokeInputTakenAtOpenAndByTheChild` conforms to it | hold, 3,107 states |
| `BigValueBrokenInvokeOpen.cfg` | the opening writes the reference into the wait and the parent does not take the value | breaks `InvokeInputHasItsObject`: the grace of the upload passes and a sweep deletes the value before the child starts |

## Not in the model

The copy of a value for a child run is a new value with an upload of its own. The size and the hash of the bytes are checked
by the code and by its tests.

## Run

```sh
cd apps/strait
scripts/check-specs.sh bigvalue
```
