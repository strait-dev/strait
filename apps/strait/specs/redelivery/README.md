# Redelivery

What several senders of one event do for its targets, when they share a dedupe key and differ in what they reach.

## Promises

| Property | Says |
|---|---|
| `Once` | a target takes the event once, whoever sends it and how often |
| `OnlyReachDecides` | a sender decides nothing for a target it does not reach: that stays due for one that does, and a failure stays a failure |
| `PayloadOfASenderThatReaches` | a target gets the payload of the sender that started it, never that of one which does not reach it |

## What each action stands for

| Action | Code |
|---|---|
| `Send` | `triggers.Service.Send` under one dedupe key. `store.AcceptEvent` holds the key until the commit, so two senders at the same moment are two steps. `domain.EventSenders` is what is `due` |
| a target | an event trigger of the source, or the waits of one environment. What a later sender has for the waits is stored with `store.SendKeyEvent`, beside the event |
| `skipped` | a filter left the target out, or its starter refused the event for good |

## Configurations

| Configuration | What it changes | Expected |
|---|---|---|
| `Redelivery.cfg` | nothing | passes |
| `RedeliveryBroken.cfg` | the first sender decides for every target | `OnlyReachDecides` breaks |
| `RedeliveryBrokenPayload.cfg` | a later sender starts targets with the stored payload | `PayloadOfASenderThatReaches` breaks |

## Bounds and limits

Three targets and three senders. Not modelled: the dedupe window, run uniqueness (see `../triggers`), a send that rolls
back, and the pages of a send by prefix (`../prefix-send`).

Run: `make specs`.
