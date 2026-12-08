---------------------------- MODULE LockOrder ----------------------------
(* The row locks of the writers that can hold several runs at once. Each      *)
(* actor takes the rows of its plan one at a time and keeps them until its    *)
(* statement ends. A cycle of waits is a deadlock Postgres has to break.      *)
EXTENDS Naturals, Sequences

CONSTANTS
  \* A set move locks the open attempts itself, in run order, before it writes.
  SetOrdersAttempts,
  \* The silence fence takes a run before its attempt, like every other move.
  SilenceLocksRunFirst,
  \* The heartbeat batch takes attempts in run order.
  BeatOrdered,
  \* A heartbeat of one run takes no explicit lock, so it holds the one attempt its update writes
  \* and nothing else. Without the guard the same plain update would be used for two runs.
  LoneBeatHoldsOne

Actors == {"set", "silent", "beat", "lone", "single"}

Run1 == "run1"  Run2 == "run2"
Att1 == "att1"  Att2 == "att2"
Locks == {Run1, Run2, Att1, Att2}

Runs == <<Run1, Run2>>
InOrder == <<Att1, Att2>>
Reversed == <<Att2, Att1>>

\* The orders in which an actor may come to take its locks.
Plans(a) ==
  CASE a = "set" ->
         \* moveRunsSQL: bulk cancel and the completion batch of MoveRuns.
         IF SetOrdersAttempts THEN {Runs \o InOrder}
         ELSE {Runs \o InOrder, Runs \o Reversed}
    [] a = "silent" ->
         \* The reaper's batch of MoveRuns, fenced on the heartbeat it saw.
         IF SilenceLocksRunFirst THEN {Runs \o InOrder} ELSE {InOrder \o Runs}
    [] a = "beat" ->
         \* BatchUpdateHeartbeat writes attempts and no run.
         IF BeatOrdered THEN {InOrder} ELSE {InOrder, Reversed}
    [] a = "lone" ->
         \* beatRuns of one run: a plain update of its open attempt.
         IF LoneBeatHoldsOne THEN {<<Att1>>, <<Att2>>} ELSE {InOrder, Reversed}
    [] a = "single" ->
         \* One move of one run.
         {<<Run2, Att2>>}

VARIABLES plan, taken, done
vars == <<plan, taken, done>>

Init ==
  /\ plan \in [Actors -> UNION {Plans(a) : a \in Actors}]
  /\ \A a \in Actors : plan[a] \in Plans(a)
  /\ taken = [a \in Actors |-> 0]
  /\ done = [a \in Actors |-> FALSE]

Held(a) == IF done[a] THEN {} ELSE {plan[a][i] : i \in 1..taken[a]}
Free(lock, a) == \A other \in Actors \ {a} : lock \notin Held(other)

Take(a) ==
  /\ ~done[a]
  /\ taken[a] < Len(plan[a])
  /\ Free(plan[a][taken[a] + 1], a)
  /\ taken' = [taken EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<plan, done>>

Commit(a) ==
  /\ ~done[a]
  /\ taken[a] = Len(plan[a])
  /\ done' = [done EXCEPT ![a] = TRUE]
  /\ UNCHANGED <<plan, taken>>

Finished == (\A a \in Actors : done[a]) /\ UNCHANGED vars

Next == Finished \/ \E a \in Actors : Take(a) \/ Commit(a)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ taken \in [Actors -> 0..4]
  /\ done \in [Actors -> BOOLEAN]

\* Two writers never hold the same row.
Exclusive == \A a, b \in Actors : a # b => Held(a) \cap Held(b) = {}
=============================================================================
