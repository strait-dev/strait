# logdrainpending

Which log drains one claim looks at. Each drain's cursor row keeps `fed_seq`, the last feed row
fed to its project, beside `last_seq`, the last one the drain is done with. A claim reads only
the drains where `fed_seq > last_seq`, through a partial index, so its cost follows the drains
with something to send and not the drains that exist.

The cursor, the lease and the batch themselves are [logdrain](../logdrain/README.md).

## Promises

| Name | Meaning |
|---|---|
| `UnsentRowsAreListed` | a drain no node holds, with a feed row past its cursor, is one a claim reads |
| `EveryRowIsSentOrExpires` | every fed row reaches the drain, unless retention removes it first |
| `IdleDrainsLeaveTheList` | a drain with nothing left does not stay on the list |

## Configurations

| File | Change | Result |
|---|---|---|
| `LogDrainPending.cfg` | the design, with runs fed past a drain the relay did not see | passes |
| `LogDrainPendingExact.cfg` | the design, with every drain seen by the relay | passes, and a drain no node holds is listed at every step |
| `LogDrainPendingBroken.cfg` | the sweep writes `fed_seq = last_seq` without checking what it read | a row fed between the read and the write is never listed |
| `LogDrainPendingBrokenMarkFirst.cfg` | the relay marks the drain in a step before the row commits | the sweep unlists the drain in between |
| `LogDrainPendingBrokenNoRepair.cfg` | a run is fed past a drain the relay did not see, and nothing lists the drain again | the run is never sent |
| `LogDrainPendingBrokenNoSettle.cfg` | no sweep unlists a drain whose rows expired | the drain is read by every claim from then on |

## What each action stands for

| Action | Code |
|---|---|
| `Feed` | `CreateOutboxLogDrainRuns`: one statement inserts the feed rows and writes `fed_seq` on the cursor rows of the project's drains, inside the fenced relay pass |
| `Claim` | `ClaimLogDrains`, which reads the listed drains, locks them in key order and leases them only while `last_seq` is what it read |
| `Advance` | `AdvanceLogDrain` |
| `Expire` | rows that leave the feed without being sent. `SweepLogDrainFeed` removes a row only after every drain passed it, so this stands for a deleted project or a repair by hand |
| `MissedFeed` | a drain created while a relay pass ran: the pass wrote no mark for it |
| `Fix` | the repair statement of `SweepLogDrainFeed`: it raises `fed_seq` for a drain with a fed row past both marks |
| `SweepRead`, `SweepWrite` | the last statement of `SweepLogDrainFeed`: its snapshot picks drains with nothing past the cursor, and its update writes only while `fed_seq` and `last_seq` are still what it read |

`fed_seq` is written by the relay and the sweep only, and `last_seq` by the holder of the lease
only, so neither side can lose the other's write.
