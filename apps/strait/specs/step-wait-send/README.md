# An event sent to a pipeline step

## Promise

A received event always completes the step that waited for it, and no event is received for a
canceled pipeline. A step that an operator skips or completes leaves no open wait behind.

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `store.ReceiveEvents`, in the timer batch that delivers the event, after `store.LockPipelineRunsOfTimers` |
| `Mark`, `Complete`, `Crash` | a send that marks the wait and completes the step in a later call, and dies between the two |
| `EndByHand` | `StepCallback.SkipStep`, `StepCallback.ForceCompleteStep` and the skip of the steps after a failed one: the step and its wait end in one transaction that holds the run |
| `CancelRun`, `CancelRest` | a pipeline cancel: the run ends, then its steps and waits |

The transaction locks the pipeline run's row before it writes the wait and the step, the order the
paths that advance a pipeline use. The pipeline advances in the same transaction; that is in
[steptransition](../steptransition/README.md). How the event finds its waits is in [event-wait](../event-wait/README.md).

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/step-wait-send
everystate StepWaitSend.tla                                            # exit 0
everystate -config StepWaitSendBroken.cfg StepWaitSend.tla             # exit 12, NotStranded
everystate -config StepWaitSendBrokenCanceled.cfg StepWaitSend.tla     # exit 12, NoLateReceive
everystate -config StepWaitSendBrokenHand.cfg StepWaitSend.tla         # exit 12, NoDeadWait
```

## Bounds and limits

One pipeline run, one step, one wait and one sender. Timeouts of the wait are not modeled.
