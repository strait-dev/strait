# A sink that cannot take its rows

`SinkOwed.tla` models what the outbox relay does when one sink cannot take its rows: webhook
deliveries, notification deliveries, the log drain feed, the job health rollup or the Record. The event
is published for every other sink, and what the broken one did not get is noted in `event_sink_owed` in
the same transaction. The relay writes it later.

```sh
cd apps/strait
everystate -config specs/sinkowed/SinkOwed.cfg specs/sinkowed/SinkOwed.tla
```

## Promises

| Promise | Meaning |
|---|---|
| `NothingLost` | a published event has its row in each sink, or is owed there, or was given up on there |
| `WrittenOnce` | a retry makes no second row, also in `run_stats`, which has no key to drop one |
| `InOrder` | a sink gets the rows of one object in the order of its events |
| `OnlyTheBrokenSinkWaits` | a sink that always worked is owed nothing, whatever the others do |
| `OnlyPoisonGivenUp` | an outage, however long, makes the relay give up on nothing |
| `EverySinkIsServed` | every event reaches a sink that works in the end, also when another never recovers |

## What each action stands for

| Action | Code, in `internal/events` unless named |
|---|---|
| `Pass` | `Relay.deliver`: `share` decides what each sink is owed at once, all sinks are written together or else by `Relay.deliverApart`, and the note is `store.NoteOwedSinks` next to `MarkOutboxEvents` |
| `Try` | `Relay.tryOut`: one statement for all, then one event at a time |
| `Retry` | `Relay.retrySink`: `store.ListOwedSinkEvents` gives the first owed event of each object, the one that has waited longest since its last try first, and `store.SettleOwedSinkEvents` clears what was written |
| `avoided`, `proof` | `sinkStates`, in the memory of the leader |
| `Crash` | another relay takes over and starts with empty `sinkStates` |
| `Breaks`, `Recovers` | the table refuses rows, or a lock on it is not had in time; and takes them again |

## Configurations

| File | Model | Result today |
|---|---|---|
| `SinkOwed.cfg` | the code: two sinks, four events of two objects, one outage that may never end, one relay replaced | holds, 960 distinct states |
| `SinkOwedPoison.cfg` | the same with an event that one sink can never take, and one failure enough to call a sink down | holds, 7,762 states |
| `SinkOwedBroken.cfg` | the rule before: a row that fails holds the event back for every sink | `EverySinkIsServed` fails |
| `SinkOwedBrokenNote.cfg` | the note does not commit with the mark | `NothingLost` fails |
| `SinkOwedBrokenClear.cfg` | the note is cleared after the transaction that wrote the row | `WrittenOnce` fails |
| `SinkOwedBrokenOrder.cfg` | a later event does not wait behind an owed one of its object | `InOrder` fails |
| `SinkOwedBrokenCount.cfg` | every failed try counts toward the limit | `OnlyPoisonGivenUp` fails |
| `SinkOwedBrokenTurns.cfg` | the oldest row is always tried first | `EverySinkIsServed` fails: rows that can never be written hide the rest |

## Left out

- The fence and the election, which let one pass or retry run at a time: [outbox](../outbox/README.md).
- An event that fails as a whole: a cache barrier that Redis refused, a payload version this relay does
  not know. It is not published, for any sink, as the outbox model says.
- The waits. A retry can happen at any moment here, which allows more than the backoff does.
- A failed try counts when the sink took a row since the last one. With as many separate outages as
  there are tries, each ending and starting between two tries of the same event, the relay would give up
  on an event that is not at fault. The limit is 10.
- A timeout, after which the rest of the batch is not tried in that transaction and the next retry tries one event.
- Two events of one object that are committed out of order ([outbox](../outbox/README.md), "Producers of
  one run are serialized").
