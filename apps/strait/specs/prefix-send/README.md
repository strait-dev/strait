# A series of sends by prefix

## Promise

A caller that follows the answers of a send by prefix (`more`, `next_after`) reaches every key that
has an open wait through the whole series, and no key gets an event twice from it.

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `store.SendPrefixEvents`: one statement stores one event for each of the first `eventPrefixKeyLimit` keys after the cursor and says whether it found more |
| `Close` | a wait that ends by another event, a timeout or a cancel |

The statement takes no lock. A wait that opens on a key meets an event through the key lock of its
own opening, as with a send by key; that is in [event-wait](../event-wait/README.md) and
[workflowwaitlocks](../workflowwaitlocks/README.md). The row lock order is not changed.

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/prefix-send
everystate PrefixSend.tla                                         # exit 0
everystate -config PrefixSendBroken.cfg PrefixSend.tla            # exit 12, Once
everystate -config PrefixSendBrokenAnswer.cfg PrefixSend.tla      # exit 12, NothingMissed
```

`PrefixSendBroken.cfg` starts every send at the first key, as the code did before the cursor: the
first keys get an event again and again and the later ones never. `PrefixSendBrokenAnswer.cfg` never
says that keys are left.

## Bounds and limits

Five keys, a bound of two keys for a send, waits that close at any time. Waits that open during the
series are not modeled: a wait opened after a send passed its key is not reached by that series, as
the route documents.
