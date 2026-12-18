# The ends of a workflow run

A workflow run that is canceled, reaches its deadline or the end of its start window, while its call completes it and saves
steps, and while a child run of `step.invoke` runs. The sweeps read the run first and write it later, so an end can come
after another one.

A cancel during a step and its cleanup run are in [workflowcall](../workflowcall/README.md) and [workflowcleanup](../workflowcleanup/README.md); the cancel
of a child run in [workflowwait](../workflowwait/README.md).

## Promises

1. One end wins: the run ends once (`OneEnd`), and a final run never moves (`FinalStays`).
2. Nothing is saved after the end, and no child run is created (`NothingAfterEnd`).
3. A child never outlives the deadline of its parent (`ChildInsideDeadline`).
4. No deadline and no start window ends a run early by the clock of the database (`NeverEarly`).
5. Only a run that never started expires (`ExpiredNeverStarted`).
6. Every run ends (`Ends`), and its child with it (`ChildStops`). `runs.state` takes only legal moves (`RunMovesLegal`).

## Rules the code must follow

1. **Every end is one `UPDATE ... WHERE state IN (<open states>)`**: a cancel, the deadline sweep, the sweep of start
   windows and the outcome of the call. A sweep that read the run as due a while ago writes nothing when another end came
   first, and its cleanup run and its notice are not made.
2. **Every end closes the open `run_attempts` row in its transaction**, as every move that takes the right to save away.
   The save locks that row and checks the claim, so a save after the end is refused with `run_ended`, and so is the save
   that would create a child.
3. **The deadline of a child is the earlier of its own timeout and the deadline of its parent**, computed once when the
   save creates it. A child of a parent without a deadline has its own timeout only.
4. **The start window moves only a run that never started**: `WHERE state IN ('scheduled', 'queued')` and no claim yet.
   A run that was claimed and went back to the queue after a lost lease has started.
5. **Due times are compared with `now()` in the statement**, never with the clock of the engine.

## What each action stands for

| Action | Code |
|---|---|
| `Claim`, `Save`, `Suspend`, `Complete`, `Stop`, `Crash`, `LeaseOut` | the call of the run, see [workflowcall](../workflowcall/README.md) |
| `Invoke` | the save that opens `step.invoke` (`store.Queries.OpenWorkflowWaits`) and the timer that creates the child run (`store.Queries.StartWorkflowChildAdmitted`, with `workflows.ChildDeadline`) |
| `ChildEnds`, `ChildTimesOut`, `CancelChild`, `Tell` | the child ends, reaches its deadline, is canceled after its parent, and its end reaches the parent: `workflows.ChildCancels.FireTaken` and `store.Queries.ReadWorkflowChildEnds` |
| `Ask`, `Write` | a cancel, the deadline sweep or the sweep of start windows reads the run as due, and later writes it: `store.Queries.CancelWorkflowRun`, `pipelines.TimerDriver.timeOutRuns` for the `run_deadline` timer, and `scheduler.Reaper.reapExpired` |
| `Tick` | the clock of the database |

## Configurations

| Configuration | Mutation | Result |
|---|---|---|
| `Deadline.cfg`, `DeadlineLive.cfg` | the design: deadline 3, start window 1, a child with a timeout of 5, 1 fault | hold, 5,847 states |
| `DeadlineBroken.cfg` | an end writes the run without asking for its state | breaks `OneEnd` |
| `DeadlineBrokenOpenClaim.cfg` | an end leaves the attempt of the call open | breaks `NothingAfterEnd` |
| `DeadlineBrokenChildTimeout.cfg` | a child gets its own timeout only | breaks `ChildInsideDeadline` |
| `DeadlineBrokenOwnClock.cfg` | a sweep compares with a clock that is ahead | breaks `NeverEarly` |
| `DeadlineBrokenStartedExpires.cfg` | the start window looks at the state only | breaks `ExpiredNeverStarted` |

## Left out

One run, one child, one cancel. A pause, and the deadline of a run that waits for an event or a sleep, are the same moves
from other states. The cleanup run that follows each end is in [workflowcleanup](../workflowcleanup/README.md).

## Run

```sh
cd apps/strait
scripts/check-specs.sh deadline
```
