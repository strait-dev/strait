# A series of sends by prefix

## Promise

A caller that follows the answers of a send by prefix (`more`, `next_after`) reaches every key that
has an open wait through the whole series, and no key gets an event twice from it. With a dedupe key
that holds too when answers get lost and the caller sends the same page again.

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `triggers.Service.Send` with a key prefix, in one transaction: `store.AcceptEvent` finds or stores the record of the page, `store.SendPrefixEvents` stores one event for each of the first `eventPrefixKeyLimit` keys after the cursor and says whether it found more, and `store.SetEventOutcomes` saves the answer with the record |
| `Send(FALSE)` | the same, with an answer that the caller never gets; it sends the page again |
| `Close` | a wait that ends by another event, a timeout or a cancel |

Senders that reach different waits may follow one send, each with its own pages. `store.SendPrefixEvents` leaves out a
key that another of them stored an event for, and holds the send key while it looks, so one wait gets the send once.
The model has one sender; `TestSend_REST585_SendersOfOneSendByPrefixShareTheWaits` runs two.

The statement takes no lock on a wait. A wait that opens on a key meets an event through the key lock of its
own opening, as with a send by key; that is in [event-wait](../event-wait/README.md) and
[workflowwaitlocks](../workflowwaitlocks/README.md). The row lock order is not changed.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/prefix-send
everystate PrefixSend.tla                                         # exit 0
everystate -config PrefixSendBroken.cfg PrefixSend.tla            # exit 12, Once
everystate -config PrefixSendBrokenAnswer.cfg PrefixSend.tla      # exit 12, NothingMissed
everystate -config PrefixSendBrokenNoRecord.cfg PrefixSend.tla    # exit 12, Once
everystate -config PrefixSendBrokenOneRecord.cfg PrefixSend.tla   # exit 12, Ends
```

`PrefixSendBroken.cfg` starts every send at the first key, as the code did before the cursor: the
first keys get an event again and again and the later ones never. `PrefixSendBrokenAnswer.cfg` never
says that keys are left. `PrefixSendBrokenNoRecord.cfg` is a send without a dedupe key whose answer gets
lost: the repeat sends the page again. `PrefixSendBrokenOneRecord.cfg` finds the record by the dedupe key
alone, without the cursor: every later page is answered as a repeat of the first one, and the series never
ends.

## Bounds and limits

Five keys, a bound of two keys for a send, two lost answers, waits that close at any time. Waits that open during the
series are not modeled: a wait opened after a send passed its key is not reached by that series, as
the route documents.
