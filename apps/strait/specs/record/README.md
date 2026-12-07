# Record chain

## Promise

Concurrent appends in one project never fork the chain or leave a gap, a crash between the steps
of an append leaves nothing that verifies wrong, retention keeps the surviving chain valid, and
the verifier never reports an untouched chain as broken.

## What each action stands for

| Action | Code |
|---|---|
| `ReadHead` | `store.appendRecordEntry`: `SELECT ... FOR UPDATE` on `record_heads` |
| `Insert` | `store.appendRecordEntry`: `INSERT INTO record_entries` |
| `Commit` | `store.appendRecordEntry`: head update, then the commit of the caller's transaction |
| `Crash` | the process dies or the recorded change fails, and PostgreSQL rolls back |
| `TrimStart`, `TrimCommit`, `TrimCrash` | `store.TrimRecordChain`: anchor, delete and `audit.retention_trimmed` entry in one transaction under the head lock |
| `VerifyAtOnce` | `store.readRecordChain`: anchor, head and entries from one statement |

## Run

```sh
# npm install -g everystate; `make specs` from apps/strait runs every spec
cd apps/strait/specs/record
everystate Record.tla                                  # exit 0
everystate -config RecordBroken.cfg Record.tla         # exit 12, NoFork
everystate -config RecordBrokenCommit.cfg Record.tla   # exit 12, ChainValid
everystate -config RecordBrokenVerify.cfg Record.tla   # exit 12, NoFalseAlarm
```

The broken configurations remove one guard each:

- `RecordBroken.cfg` reads the head without locking it. Two writers read the same head and commit
  two entries with the same `seq`.
- `RecordBrokenCommit.cfg` commits the entry before the head. A crash leaves an entry the head
  does not cover.
- `RecordBrokenVerify.cfg` reads the anchor and the chain in two statements. A trim commits
  between them and the verifier reports a broken chain.

## Bounds and limits

Three writers with two appends each and two retention runs. A hash is modelled as the history it
covers, so hash collisions and the HMAC signature are outside the model, and so is a writer that
edits rows directly (tamper detection is covered by tests). One project is modelled because chains
share no rows.
