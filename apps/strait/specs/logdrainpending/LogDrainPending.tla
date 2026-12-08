-------------------------- MODULE LogDrainPending --------------------------
\* Which drains a claim looks at. A drain's cursor row holds the last feed row
\* fed to its project (mark) beside the last one it is done with (cursor), and a
\* claim reads only the drains where mark is past cursor. One drain is enough:
\* the work list is a property of each cursor row on its own.
EXTENDS Integers

CONSTANTS
  Runs,         \* finished runs the relay feeds
  AtomicMark,   \* FALSE: the relay marks the drain before the row commits
  Settle,       \* FALSE: no sweep takes a drain with nothing left off the list
  Guarded,      \* FALSE: the sweep writes without checking what it read
  Racy,         \* TRUE: a run can be fed past a drain whose creation the relay did not see
  Repair        \* FALSE: nothing raises the mark of a drain the relay missed

NoSnap == <<-1, -1>>

VARIABLES
  fed,      \* rows the relay has marked, so the next one is fed + 1
  rows,     \* feed rows committed and still there
  mark,     \* fed_seq
  cursor,   \* last_seq
  batch,    \* end of the claimed batch, 0 when no node holds the drain
  sent,     \* rows the drain received
  expired,  \* rows retention removed
  snap      \* what the sweep read before it writes

vars == <<fed, rows, mark, cursor, batch, sent, expired, snap>>

Past(c) == {r \in rows : r > c}
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

\* Rows marked whose insert has not committed. Only the non-atomic relay has any.
Open == {r \in 1..fed : r \notin rows /\ r \notin sent /\ r \notin expired}

Init ==
  /\ fed = 0
  /\ rows = {}
  /\ mark = 0
  /\ cursor = 0
  /\ batch = 0
  /\ sent = {}
  /\ expired = {}
  /\ snap = NoSnap

\* The fenced relay pass is one at a time, so nothing is fed while a row is open.
Feed ==
  /\ fed < Runs
  /\ Open = {}
  /\ fed' = fed + 1
  /\ mark' = fed + 1
  /\ rows' = IF AtomicMark THEN rows \cup {fed + 1} ELSE rows
  /\ UNCHANGED <<cursor, batch, sent, expired, snap>>

\* The drain was created while the relay pass ran, and neither saw the other.
MissedFeed ==
  /\ Racy
  /\ fed < Runs
  /\ Open = {}
  /\ fed' = fed + 1
  /\ rows' = rows \cup {fed + 1}
  /\ UNCHANGED <<mark, cursor, batch, sent, expired, snap>>

\* The sweep lists a drain again when the feed holds a row past both marks.
Fix ==
  /\ Repair
  /\ rows # {}
  /\ Max(rows) > mark
  /\ Max(rows) > cursor
  /\ mark' = Max(rows)
  /\ UNCHANGED <<fed, rows, cursor, batch, sent, expired, snap>>

Commit ==
  /\ Open # {}
  /\ rows' = rows \cup Open
  /\ UNCHANGED <<fed, mark, cursor, batch, sent, expired, snap>>

Claim ==
  /\ batch = 0
  /\ mark > cursor
  /\ Past(cursor) # {}
  /\ batch' = Max(Past(cursor))
  /\ UNCHANGED <<fed, rows, mark, cursor, sent, expired, snap>>

Advance ==
  /\ batch # 0
  /\ sent' = sent \cup {r \in rows : r > cursor /\ r <= batch}
  /\ cursor' = batch
  /\ batch' = 0
  /\ UNCHANGED <<fed, rows, mark, expired, snap>>

\* Retention drops the oldest rows, delivered or not.
Expire ==
  /\ rows # {}
  /\ rows' = rows \ {Min(rows)}
  /\ expired' = IF Min(rows) \in sent THEN expired ELSE expired \cup {Min(rows)}
  /\ UNCHANGED <<fed, mark, cursor, batch, sent, snap>>

SweepRead ==
  /\ Settle
  /\ snap = NoSnap
  /\ batch = 0
  /\ mark > cursor
  /\ Past(cursor) = {}
  /\ snap' = <<mark, cursor>>
  /\ UNCHANGED <<fed, rows, mark, cursor, batch, sent, expired>>

\* The write is a later step: the relay or a claim may have run in between.
SweepWrite ==
  /\ snap # NoSnap
  /\ mark' = IF ~Guarded \/ <<mark, cursor>> = snap THEN cursor ELSE mark
  /\ snap' = NoSnap
  /\ UNCHANGED <<fed, rows, cursor, batch, sent, expired>>

Next == Feed \/ MissedFeed \/ Fix \/ Commit \/ Claim \/ Advance \/ Expire \/ SweepRead \/ SweepWrite

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(Commit)
  /\ WF_vars(Claim)
  /\ WF_vars(Advance)
  /\ WF_vars(SweepRead)
  /\ WF_vars(SweepWrite)
  /\ WF_vars(Fix)

TypeOK ==
  /\ fed \in 0..Runs
  /\ rows \subseteq 1..Runs
  /\ mark \in 0..Runs
  /\ cursor \in 0..Runs
  /\ batch \in 0..Runs
  /\ sent \subseteq 1..Runs
  /\ expired \subseteq 1..Runs

\* A claim can see every row the drain still has to get.
UnsentRowsAreListed == (batch = 0 /\ Past(cursor) # {}) => mark > cursor

\* Every row the relay fed is sent, unless retention removed it first.
EveryRowIsSentOrExpires ==
  \A r \in 1..Runs : (r <= fed) ~> (r \in sent \/ r \in expired)

\* A drain with nothing left does not stay on the list.
IdleDrainsLeaveTheList == <>[](mark <= cursor)
=============================================================================
