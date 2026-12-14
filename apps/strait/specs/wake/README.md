# The wake after a commit

A committed write that a listener must act on (an outbox event for the relay, a queued run for
the executors) is announced by the node that wrote it, after the commit, in a NOTIFY of its own.
The node folds the commits of a few milliseconds into one notification, and the listener also
polls. The model checks that no write is forgotten.

## What each action stands for

| Action | Code |
|---|---|
| `Commit` | a transaction on an instrumented pool whose trigger raised the wake notice (`notify_event_outbox`, `notify_queue_wake_*_stmt`) |
| `Abort` | a rollback or a refused commit: `hook.settle` drops what the connection owed |
| `Settle` | `hook.settle` after the commit, which calls `Waker.owe` |
| `Take` | `Waker.send` swaps the owed set before it runs the statement |
| `Notify`, `Reply` | the `pg_notify` statement commits on the server, then returns to the node |
| `Fail` | the statement fails or times out: `Waker.send` owes its channels again, and `Waker.Run` sends them after a pause |
| `Crash` | the node dies, with whatever it owed |
| `Receive` | `OutboxListener.Wait` or `QueueNotifier` receives the notification |
| `Tick` | the listener's poll: `Config.PollInterval` of the relay, `POLLER_INTERVAL` of the executors |
| `Pass` | `Relay.pass`, or one dequeue; a pass that found work runs again at once |

## Promises

- `WakeOnTheWay`: unless its node died, a committed write that has not been picked up has a wake
  on the way.
- `PickedUp`: every committed write is picked up, whatever happened to its wake.
- `NoWakeWithoutCommit`: a write that did not commit never owes a wake.

## Configurations

| Configuration | What it shows |
|---|---|
| `Wake.cfg` | the code as it is |
| `WakeBroken.cfg` | the owed set is cleared after the send instead of before it: a commit recorded while the statement was returning is never announced |
| `WakeBrokenNoPoll.cfg` | the listener does not poll: a node that dies between its commit and its notification strands the write |

Bounds: three writes, two nodes, one listener.

## Left out

`Nodes`, which wakes one process that another left work for, such as an engine or a gateway. A notification
of it that fails or panics is dropped and the listener polls, so for its work it is the `Crash` of this model:
`PickedUp` is the promise that is left, and [gatewayroute](../gatewayroute/README.md) loses any of its wakes.
That a panic in `Nodes.pass` does not end the loop is a test of `internal/wake`.

The coalescing window and the relay's `PassSpacing`, a pause before the relay waits for a
notification (both timing only: the model has no clock, and a delay is a stutter step, so the
promises hold with or without it; that the pause drops no wake is covered by
`TestRelayPassSpacing` in `internal/events`), several listeners, and the executors' claim, which
[claim](../claim/README.md) models. The notice and the transaction status it is read from are
covered by `internal/wake/wake_integration_test.go` against PostgreSQL.
