# Record chain

## Promise

Concurrent appends in one project, each adding a batch of entries, never fork the chain or leave a
gap, a crash between the steps of an append leaves nothing that verifies wrong, the
log drain is told of every committed entry exactly once (by a `record.appended` event, or by the
event relay that appended the entry itself), retention keeps the surviving
chain valid, and the verifier never reports an untouched chain as broken.

## What each action stands for

| Action | Code |
|---|---|
| `ReadHead` | `store.appendRecordEntries`: `lockRecordHeads` (`SELECT ... FOR UPDATE` on `record_heads`), then the batch's `seq` and hashes built in memory |
| `Insert` | `store.insertRecordEntries`: one `INSERT INTO record_entries` for the batch |
| `Commit` | `store.moveRecordHeads` and `store.publishRecordAppends`, then the commit of the caller's transaction. With `DirectModes = {TRUE}` it is `store.AppendAuditEventsUnannounced`: no event is written, and `Relay.afterCommit` hands the stored entries to the drain after the pass commits |
| `Crash` | the process dies or the recorded change fails, and PostgreSQL rolls back |
| `TrimStart`, `TrimCommit`, `TrimCrash` | `store.TrimRecordChain`: anchor, delete and `audit.retention_trimmed` entry in one transaction under the head lock |
| `VerifyAtOnce` | `store.readRecordChain`: anchor, head and entries from one statement |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/record
everystate Record.tla                                  # exit 0
everystate -config RecordBroken.cfg Record.tla         # exit 12, NoFork
everystate -config RecordBrokenBatch.cfg Record.tla    # exit 12, NoFork
everystate -config RecordDirect.cfg Record.tla         # exit 0, the relay forwards its own entries
everystate -config RecordBrokenRange.cfg Record.tla    # exit 12, NamedOnce
everystate -config RecordBrokenForward.cfg Record.tla  # exit 12, NamedOnce
everystate -config RecordBrokenDouble.cfg Record.tla   # exit 12, NamedOnce
everystate -config RecordBrokenCommit.cfg Record.tla   # exit 12, ChainValid
everystate -config RecordBrokenVerify.cfg Record.tla   # exit 12, NoFalseAlarm
```

The broken configurations remove one guard each:

- `RecordBroken.cfg` reads the head without locking it. Two writers read the same head and commit
  two entries with the same `seq`.
- `RecordBrokenBatch.cfg` builds every entry of a batch from the head that was read, not from the
  entry before it. One append commits two entries with the same `seq`.
- `RecordBrokenRange.cfg` names only the last entry of a batch in `record.appended`. The others
  never reach the log drain.
- `RecordBrokenForward.cfg` is the relay's append that writes no event and does not forward the
  entries either. They never reach the log drain.
- `RecordBrokenDouble.cfg` is the relay's append that forwards the entries and also writes the
  event. The drain gets each entry twice.
- `RecordBrokenCommit.cfg` commits the entry before the head. A crash leaves an entry the head
  does not cover.
- `RecordBrokenVerify.cfg` reads the anchor and the chain in two statements. A trim commits
  between them and the verifier reports a broken chain.

## Bounds and limits

The two paths are checked in separate configurations (`Record.cfg` all announced, `RecordDirect.cfg`
all forwarded), because each commit adds its own range to the drain's list independently of the
others, and one configuration with both modes is too large to enumerate. The model does not cover
the process that dies after the commit and before the drain call. That window is the same for an
announced entry (the event is marked published in the pass that forwards it) and for a forwarded
one, and the drain is in memory and best effort in both.

Two writers with two appends of one or two entries each, and two retention runs: 40,342 distinct states
for `Record.cfg` and for `RecordDirect.cfg`, each in about 130 MB. The head lock makes the appends take turns,
so a third writer only waits for it; every broken configuration needs at most two writers, and each still
breaks its promise at this bound. Three writers made it 2,728,678 states and 4.5 GB: a hash is the history
it covers, so a state grows with the square of the chain, and the check ran out of memory on a machine of
8 GB beside anything else. The release check runs that bound on a larger machine:

```sh
cd apps/strait/specs/record
for c in Record RecordDirect; do
  sed 's/Writers = {w1, w2}/Writers = {w1, w2, w3}/' $c.cfg > /tmp/${c}3.cfg
  everystate -workers auto -config /tmp/${c}3.cfg Record.tla   # exit 0, 2,728,678 states
done
```

A hash is
modelled as the history it covers, so hash collisions and the HMAC signature are outside the
model, and so is a writer that edits rows directly (tamper detection is covered by tests).

One chain is modelled. A batch that spans chains locks their heads in project order in one
statement, which is covered by an integration test and not by the model. Around the first entry of
a chain that order does not hold: PostgreSQL may then abort one of two such batches for a
deadlock, and its writer (the audit drainer or the event relay) appends one entry at a time.
