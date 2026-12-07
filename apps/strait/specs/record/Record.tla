------------------------------- MODULE Record -------------------------------
\* One project's Record: a hash chain with a head row, appended concurrently,
\* trimmed from the oldest end by retention, and read by the verifier.
\*
\* A hash is modelled as the history it covers (the sequence of entry names from
\* the first entry), so two different chains never share a hash.

EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Writers,          \* concurrent transactions that append
  AppendsEach,      \* appends each writer attempts
  Trims,            \* retention runs
  HeadLock,         \* TRUE: the head row is locked before it is read
  OneTransaction,   \* TRUE: entry and head are committed together
  OneSnapshot       \* TRUE: the verifier reads everything from one snapshot

VARIABLES
  entries,    \* committed entries: records [seq, prev, hash]
  head,       \* committed head row: [seq, hash]
  anchor,     \* newest committed retention anchor: [seq, hash]
  lock,       \* holder of the head row lock, or "free"
  pc,         \* program counter of each writer
  buffer,     \* each writer's uncommitted entry
  done,       \* appends each writer has finished
  trimPc,     \* program counter of the retention job
  trimTo,     \* seq the running trim deletes up to
  trimmed,    \* retention runs committed
  verifyPc,   \* program counter of the verifier
  seen,       \* anchor the verifier read, when it reads in two steps
  verdict     \* "none", "valid" or "broken"

vars == <<entries, head, anchor, lock, pc, buffer, done,
          trimPc, trimTo, trimmed, verifyPc, seen, verdict>>

Genesis == [seq |-> 0, hash |-> <<>>]
NoEntry == [seq |-> 0, prev |-> <<>>, hash |-> <<>>]
Retention == "retention"

\* The entry an append builds from the head it read.
Link(h, name) == [seq |-> h.seq + 1, prev |-> h.hash, hash |-> Append(h.hash, name)]

\* The verifier: from the anchor, the surviving entries must be dense in seq,
\* each linked to the one before, and end at the head.
Valid(from, all, tip) ==
  LET live == {e \in all : e.seq > from.seq}
  IN /\ tip.seq >= from.seq
     /\ Cardinality(live) = tip.seq - from.seq
     /\ \A n \in (from.seq + 1)..tip.seq : \E e \in live : e.seq = n
     /\ \A e \in live :
          IF e.seq = from.seq + 1
          THEN e.prev = from.hash
          ELSE \E p \in live : p.seq = e.seq - 1 /\ p.hash = e.prev
     /\ IF live = {}
        THEN tip.hash = from.hash
        ELSE \E e \in live : e.seq = tip.seq /\ e.hash = tip.hash

Init ==
  /\ entries = {}
  /\ head = Genesis
  /\ anchor = Genesis
  /\ lock = "free"
  /\ pc = [w \in Writers |-> "idle"]
  /\ buffer = [w \in Writers |-> NoEntry]
  /\ done = [w \in Writers |-> 0]
  /\ trimPc = "idle"
  /\ trimTo = 0
  /\ trimmed = 0
  /\ verifyPc = "idle"
  /\ seen = Genesis
  /\ verdict = "none"

\* store.appendRecordEntry: SELECT ... FOR UPDATE on record_heads, then build
\* the entry with seq + 1 from what was read.
ReadHead(w) ==
  /\ pc[w] = "idle"
  /\ done[w] < AppendsEach
  /\ HeadLock => lock = "free"
  /\ lock' = IF HeadLock THEN w ELSE lock
  /\ buffer' = [buffer EXCEPT ![w] = Link(head, <<w, done[w]>>)]
  /\ pc' = [pc EXCEPT ![w] = "read"]
  /\ UNCHANGED <<entries, head, anchor, done, trimPc, trimTo, trimmed, verifyPc, seen, verdict>>

\* store.appendRecordEntry: INSERT INTO record_entries. Not visible to others
\* until the transaction commits.
Insert(w) ==
  /\ pc[w] = "read"
  /\ entries' = IF OneTransaction THEN entries ELSE entries \cup {buffer[w]}
  /\ pc' = [pc EXCEPT ![w] = "inserted"]
  /\ UNCHANGED <<head, anchor, lock, buffer, done, trimPc, trimTo, trimmed, verifyPc, seen, verdict>>

\* UPDATE record_heads and COMMIT of the caller's transaction.
Commit(w) ==
  /\ pc[w] = "inserted"
  /\ entries' = entries \cup {buffer[w]}
  /\ head' = [seq |-> buffer[w].seq, hash |-> buffer[w].hash]
  /\ lock' = IF lock = w THEN "free" ELSE lock
  /\ done' = [done EXCEPT ![w] = @ + 1]
  /\ pc' = [pc EXCEPT ![w] = "idle"]
  /\ buffer' = [buffer EXCEPT ![w] = NoEntry]
  /\ UNCHANGED <<anchor, trimPc, trimTo, trimmed, verifyPc, seen, verdict>>

\* The process dies, or the change it records fails, before the commit.
\* PostgreSQL rolls the transaction back and releases the row lock.
Crash(w) ==
  /\ pc[w] # "idle"
  /\ lock' = IF lock = w THEN "free" ELSE lock
  /\ pc' = [pc EXCEPT ![w] = "idle"]
  /\ buffer' = [buffer EXCEPT ![w] = NoEntry]
  /\ UNCHANGED <<entries, head, anchor, done, trimPc, trimTo, trimmed, verifyPc, seen, verdict>>

\* store.TrimRecordChain: lock the head, pick the newest seq older than the
\* cutoff (any seq the chain still holds).
TrimStart ==
  /\ trimPc = "idle"
  /\ trimmed < Trims
  /\ lock = "free"
  /\ \E n \in (anchor.seq + 1)..head.seq : trimTo' = n
  /\ lock' = Retention
  /\ trimPc' = "locked"
  /\ UNCHANGED <<entries, head, anchor, pc, buffer, done, trimmed, verifyPc, seen, verdict>>

\* One transaction: write the retention anchor, delete the prefix, and append
\* the audit.retention_trimmed entry.
TrimCommit ==
  /\ trimPc = "locked"
  /\ \E last \in {e \in entries : e.seq = trimTo} :
       LET marker == Link(head, <<Retention, trimmed>>)
       IN /\ anchor' = [seq |-> trimTo, hash |-> last.hash]
          /\ entries' = {e \in entries : e.seq > trimTo} \cup {marker}
          /\ head' = [seq |-> marker.seq, hash |-> marker.hash]
  /\ lock' = "free"
  /\ trimPc' = "idle"
  /\ trimmed' = trimmed + 1
  /\ UNCHANGED <<pc, buffer, done, trimTo, verifyPc, seen, verdict>>

TrimCrash ==
  /\ trimPc = "locked"
  /\ lock' = "free"
  /\ trimPc' = "idle"
  /\ UNCHANGED <<entries, head, anchor, pc, buffer, done, trimTo, trimmed, verifyPc, seen, verdict>>

\* store.readRecordChain: one statement returns the anchor, the head and the
\* entries, so they come from one snapshot.
VerifyAtOnce ==
  /\ OneSnapshot
  /\ verifyPc = "idle"
  /\ verdict' = IF Valid(anchor, entries, head) THEN "valid" ELSE "broken"
  /\ verifyPc' = "done"
  /\ UNCHANGED <<entries, head, anchor, lock, pc, buffer, done, trimPc, trimTo, trimmed, seen>>

\* The alternative: read the anchor in one statement and the chain in the next.
VerifyReadAnchor ==
  /\ ~OneSnapshot
  /\ verifyPc = "idle"
  /\ seen' = anchor
  /\ verifyPc' = "anchored"
  /\ UNCHANGED <<entries, head, anchor, lock, pc, buffer, done, trimPc, trimTo, trimmed, verdict>>

VerifyReadChain ==
  /\ verifyPc = "anchored"
  /\ verdict' = IF Valid(seen, entries, head) THEN "valid" ELSE "broken"
  /\ verifyPc' = "done"
  /\ UNCHANGED <<entries, head, anchor, lock, pc, buffer, done, trimPc, trimTo, trimmed, seen>>

Next ==
  \/ \E w \in Writers : ReadHead(w) \/ Insert(w) \/ Commit(w) \/ Crash(w)
  \/ TrimStart \/ TrimCommit \/ TrimCrash
  \/ VerifyAtOnce \/ VerifyReadAnchor \/ VerifyReadChain

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ lock \in Writers \cup {"free", Retention}
  /\ pc \in [Writers -> {"idle", "read", "inserted"}]
  /\ done \in [Writers -> 0..AppendsEach]
  /\ trimPc \in {"idle", "locked"}
  /\ verifyPc \in {"idle", "anchored", "done"}
  /\ verdict \in {"none", "valid", "broken"}

\* No fork: a seq names one entry.
NoFork == \A a, b \in entries : a.seq = b.seq => a = b

\* The committed chain is dense and linked from the newest anchor to the head,
\* after any mix of appends, rollbacks, crashes and trims.
ChainValid == Valid(anchor, entries, head)

\* With nothing tampered, the verifier never reports a broken chain.
NoFalseAlarm == verdict # "broken"
=============================================================================
