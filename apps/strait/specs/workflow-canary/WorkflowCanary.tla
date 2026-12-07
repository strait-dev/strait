------------------------------ MODULE WorkflowCanary ------------------------------
\* One active workflow canary, moved by hand and by the health evaluator of
\* every replica. An evaluator reads the row, judges the health of the target
\* version, and writes some time later.
EXTENDS Naturals

CONSTANTS
  Evaluators,   \* replicas running the evaluator
  MaxMoves,     \* bound on the writes to the row
  Fenced,       \* the evaluator's write requires the row to be the one it read
  Atomic        \* the move and its Record entry commit together

Steps == {10, 50, 100}
Decisions == {"promote", "rollback"}

VARIABLES
  status,       \* "active", "completed" or "rolled_back"
  pct,          \* traffic of the target version
  rev,          \* stands for updated_at: every write changes it
  seen,         \* what each evaluator read, or "none"
  stale,        \* an evaluator wrote over a change made after its read
  rolled,       \* the canary has been rolled back at some point
  unrecorded,   \* evaluators that moved the canary and have yet to record it
  lost          \* a move was made and its entry will never be written

vars == <<status, pct, rev, seen, stale, rolled, unrecorded, lost>>

None == [read |-> FALSE, pct |-> 0, rev |-> 0]

TypeOK ==
  /\ status \in {"active", "completed", "rolled_back"}
  /\ pct \in Steps \cup {0}
  /\ rev \in 0..MaxMoves
  /\ stale \in BOOLEAN
  /\ rolled \in BOOLEAN
  /\ unrecorded \subseteq Evaluators
  /\ lost \in BOOLEAN

Init ==
  /\ status = "active"
  /\ pct = 10
  /\ rev = 0
  /\ seen = [e \in Evaluators |-> None]
  /\ stale = FALSE
  /\ rolled = FALSE
  /\ unrecorded = {}
  /\ lost = FALSE

NextStep(p) ==
  IF p < 10 THEN 10 ELSE IF p < 50 THEN 50 ELSE 100

Write(newStatus, newPct) ==
  /\ rev < MaxMoves
  /\ status' = newStatus
  /\ pct' = newPct
  /\ rev' = rev + 1
  /\ rolled' = (rolled \/ newStatus = "rolled_back")

\* PATCH of the traffic share; 100 completes the canary.
OperatorSet(p) ==
  /\ status = "active"
  /\ Write(IF p = 100 THEN "completed" ELSE "active", p)
  /\ UNCHANGED <<seen, stale, unrecorded, lost>>

OperatorRollback ==
  /\ status = "active"
  /\ Write("rolled_back", 0)
  /\ UNCHANGED <<seen, stale, unrecorded, lost>>

Read(e) ==
  /\ e \notin unrecorded
  /\ status = "active"
  /\ seen' = [seen EXCEPT ![e] = [read |-> TRUE, pct |-> pct, rev |-> rev]]
  /\ UNCHANGED <<status, pct, rev, stale, rolled, unrecorded, lost>>

Unchanged(e) == seen[e].rev = rev /\ seen[e].pct = pct

\* The write the evaluator makes after judging the health of what it read. A
\* hold writes nothing.
Apply(e, decision) ==
  /\ seen[e].read
  /\ seen' = [seen EXCEPT ![e] = None]
  /\ IF status = "active" /\ (Fenced => Unchanged(e))
     THEN /\ IF decision = "rollback"
             THEN Write("rolled_back", 0)
             ELSE LET next == NextStep(seen[e].pct)
                  IN Write(IF next = 100 THEN "completed" ELSE "active", next)
          /\ stale' = (stale \/ ~Unchanged(e))
          /\ unrecorded' = IF Atomic THEN unrecorded ELSE unrecorded \cup {e}
          /\ UNCHANGED lost
     ELSE UNCHANGED <<status, pct, rev, stale, rolled, unrecorded, lost>>

\* Only without Atomic: the entry is a second commit.
Record(e) ==
  /\ e \in unrecorded
  /\ unrecorded' = unrecorded \ {e}
  /\ UNCHANGED <<status, pct, rev, seen, stale, rolled, lost>>

\* The replica dies, or the second commit fails: nothing retries it.
Crash(e) ==
  /\ e \in unrecorded
  /\ unrecorded' = unrecorded \ {e}
  /\ lost' = TRUE
  /\ UNCHANGED <<status, pct, rev, seen, stale, rolled>>

Next ==
  \/ \E p \in Steps \cup {0} : OperatorSet(p)
  \/ OperatorRollback
  \/ \E e \in Evaluators : Read(e)
  \/ \E e \in Evaluators, d \in Decisions : Apply(e, d)
  \/ \E e \in Evaluators : Record(e) \/ Crash(e)

Spec == Init /\ [][Next]_vars

\* An automatic move never overwrites a change it did not see.
NoStaleMove == ~stale

\* Every automatic move reaches the Record.
NoLostEntry == ~lost

\* A rolled back canary stays rolled back.
RollbackIsFinal == rolled => status = "rolled_back"

=================================================================================
