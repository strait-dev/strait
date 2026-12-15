----------------------------- MODULE WorkflowAll ----------------------------
\* step.all: a function over items, each in a branch of its own, with a limit on the branches under way
\* and with or without failFast. Calls die and replay at any point. Design model of P5, written before
\* the code. A branch is one step, which runs at once or sleeps on a wait first.
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
  N, C,          \* items, and the limit on branches under way
  FailFast,
  MaxFaults,
  MayFail,       \* branches whose step may fail
  MayWait,       \* branches whose step waits first
  \* The rules. Each Broken configuration turns one off.
  FirstSaveWins, \* the save of a branch that has a row gives that row back
  WaitsHoldSlot, \* a branch that sleeps counts against the limit, in later calls too
  ReadAllFirst,  \* failFast looks at every saved branch before it starts one
  SaveOutcome,   \* the outcome of a failFast all is a step of its own
  ItemOrder      \* results are given in the order of the items

Branches == 1..N

VARIABLES
  row,      \* branch -> "none", "waiting", "woken", "completed", "failed": its saved step
  live,
  busy,     \* branches whose step runs in this call
  met,      \* branches this call reached, in order
  fin,      \* branches in the order this call saw them end
  outcome,  \* the saved outcome: "none", "ok" or the branch that failed first
  seen,     \* the outcomes and results customer code ever saw
  twice,    \* a branch whose saved result was replaced
  late,     \* a branch that started after a failure was saved
  run, faults

vars == <<row, live, busy, met, fin, outcome, seen, twice, late, run, faults>>

Init ==
  /\ row = [b \in Branches |-> "none"] /\ live = FALSE /\ busy = {} /\ met = {} /\ fin = <<>>
  /\ outcome = 0 /\ seen = {} /\ twice = FALSE /\ late = FALSE /\ run = "open" /\ faults = 0

Over(b) == row[b] \in {"completed", "failed"}
FailedRows == {b \in Branches : row[b] = "failed"}
InFin(b) == \E i \in 1..Len(fin) : fin[i] = b
\* A branch is under way from its start to its saved end. One that sleeps holds its place.
UnderWay == busy \cup {b \in met : row[b] \in {"waiting", "woken"} /\ (WaitsHoldSlot \/ row[b] = "woken")}

Call ==
  /\ ~live /\ run = "open"
  /\ live' = TRUE /\ busy' = {} /\ met' = {} /\ fin' = <<>>
  /\ UNCHANGED <<row, outcome, seen, twice, late, run, faults>>

\* A failure this call knows of.
KnownFailure ==
  IF ReadAllFirst THEN FailedRows # {} ELSE \E b \in FailedRows : InFin(b)

\* The loop reaches the next item: a saved branch gives its result, another one takes a place.
Reach(b) ==
  /\ live /\ outcome = 0 /\ b \notin met /\ \A a \in Branches : a < b => a \in met
  /\ IF Over(b) THEN fin' = Append(fin, b) /\ UNCHANGED <<busy, late>>
     ELSE /\ Cardinality(UnderWay) < C
          /\ ~(FailFast /\ KnownFailure)
          /\ busy' = IF row[b] = "waiting" THEN busy ELSE busy \cup {b}
          /\ late' = (late \/ (FailFast /\ FailedRows # {} /\ row[b] = "none"))
          /\ UNCHANGED fin
  /\ met' = met \cup {b}
  /\ UNCHANGED <<row, live, outcome, seen, twice, run, faults>>

\* A live call hears that a wait is over.
Hear(b) ==
  /\ live /\ outcome = 0 /\ b \in met /\ row[b] = "woken" /\ b \notin busy /\ busy' = busy \cup {b}
  /\ ~(FailFast /\ KnownFailure)
  /\ UNCHANGED <<row, live, met, fin, outcome, seen, twice, late, run, faults>>

Write(b, s) ==
  /\ row' = [row EXCEPT ![b] = IF FirstSaveWins /\ Over(b) THEN @ ELSE s]
  /\ twice' = (twice \/ (Over(b) /\ row'[b] # row[b]))

\* The step of a branch ends and is saved, or opens its wait.
Save(b) ==
  /\ live /\ b \in busy
  /\ \/ b \in MayWait /\ row[b] = "none" /\ Write(b, "waiting") /\ UNCHANGED fin
     \/ /\ b \notin MayWait \/ row[b] # "none"
        /\ \E s \in {"completed"} \cup (IF b \in MayFail THEN {"failed"} ELSE {}) : Write(b, s)
        /\ fin' = Append(fin, b)
  /\ busy' = busy \ {b}
  /\ UNCHANGED <<live, met, outcome, seen, late, run, faults>>

\* The save commits and its reply is lost: the step runs no second time, but the client sends again.
ReplyLost(b) ==
  /\ live /\ b \in busy /\ faults < MaxFaults /\ faults' = faults + 1 /\ b \notin MayWait /\ ~Over(b)
  /\ \E s \in {"completed"} \cup (IF b \in MayFail THEN {"failed"} ELSE {}) : Write(b, s)
  /\ UNCHANGED <<live, busy, met, fin, outcome, seen, late, run>>

Wake(b) ==
  /\ row[b] = "waiting" /\ row' = [row EXCEPT ![b] = "woken"]
  /\ UNCHANGED <<live, busy, met, fin, outcome, seen, twice, late, run, faults>>

Suspend ==
  /\ live /\ busy = {} /\ outcome = 0 /\ ~(FailFast /\ FailedRows # {})
  /\ \E b \in met : row[b] = "waiting"
  /\ ~\E b \in met : row[b] = "woken"
  /\ ~\E b \in Branches \ met : ENABLED Reach(b)
  /\ live' = FALSE
  /\ UNCHANGED <<row, busy, met, fin, outcome, seen, twice, late, run, faults>>

\* The results as the code gets them.
Results == IF ItemOrder THEN [b \in Branches |-> b] ELSE fin
AllOver == \A b \in Branches : InFin(b)

\* step.all returns, or throws the first failure. With SaveOutcome the server keeps the first one it got.
Return ==
  /\ live
  /\ IF outcome # 0 THEN seen' = seen \cup {<<outcome>>} /\ UNCHANGED outcome
     ELSE IF FailFast /\ KnownFailure
       \* Two branches may have failed, and a replay cannot tell from their rows which one the code saw.
       THEN \E f \in {b \in FailedRows : ReadAllFirst \/ InFin(b)} :
              /\ seen' = seen \cup {<<f>>}
              /\ outcome' = IF SaveOutcome THEN f ELSE 0
       ELSE AllOver /\ seen' = seen \cup {<<"ok", Results>>} /\ UNCHANGED outcome
  \* The code goes on. Steps of other branches may still end, and the call may die after this.
  /\ UNCHANGED <<row, live, busy, met, fin, twice, late, run, faults>>

Finish == live /\ seen # {} /\ (ENABLED Return) /\ live' = FALSE /\ run' = "over"
  /\ UNCHANGED <<row, busy, met, fin, outcome, seen, twice, late, faults>>

Crash == live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE /\ busy' = {}
  /\ UNCHANGED <<row, met, fin, outcome, seen, twice, late, run>>

Next == Call \/ Suspend \/ Return \/ Finish \/ Crash
        \/ \E b \in Branches : Reach(b) \/ Hear(b) \/ Save(b) \/ ReplyLost(b) \/ Wake(b)
Spec == Init /\ [][Next]_vars /\ WF_vars(Call) /\ WF_vars(Suspend) /\ WF_vars(Return) /\ WF_vars(Finish)
        /\ \A b \in Branches : WF_vars(Reach(b)) /\ WF_vars(Hear(b)) /\ WF_vars(Save(b)) /\ WF_vars(Wake(b))

-----------------------------------------------------------------------------
TypeOK ==
  /\ row \in [Branches -> {"none", "waiting", "woken", "completed", "failed"}]
  /\ live \in BOOLEAN /\ busy \subseteq Branches /\ met \subseteq Branches
\* The result of a branch is saved once.
SavedOnce == ~twice
\* Never more branches under way than the limit, the ones that sleep included, over all calls.
NeverAboveLimit ==
  Cardinality(busy \cup {b \in Branches : row[b] \in {"waiting", "woken"}}) <= C
\* With failFast no new branch starts after a failure is saved, also in a later call.
NoStartAfterFailure == ~late
\* Customer code sees one outcome with one list of results, in every call.
OneOutcome == Cardinality(seen) <= 1
\* Every step.all ends.
Ends == <>(run = "over")
=============================================================================
