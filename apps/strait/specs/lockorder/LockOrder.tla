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
  LoneBeatHoldsOne,
  \* A statement that ends a child a parent awaits locks the parent's counter before the child it
  \* moves; a set move that holds both also takes the parent and its runs together by run id.
  \* Without the guard the end locks the child, and takes the counter and the parent in the function
  \* it calls.
  EndLocksParentFirst

Actors == {"set", "silent", "beat", "lone", "single", "ends", "spawn"}

\* Run1 is a parent that waits for its child Run2, and Cnt is the counter row of Run1. The parent
\* is older than its child, so a statement that moves both takes the parent first.
Run1 == "run1"  Run2 == "run2"
Att1 == "att1"  Att2 == "att2"
Cnt == "cnt"
Locks == {Run1, Run2, Att1, Att2, Cnt}

Runs == <<Run1, Run2>>
InOrder == <<Att1, Att2>>
Reversed == <<Att2, Att1>>

\* The orders in which an actor may come to take its locks.
Plans(a) ==
  CASE a = "set" ->
         \* moveRunsSQL: bulk cancel and the completion batch of MoveRuns. Over a parent and the
         \* child it awaits, it takes the counter of the parent first.
         LET base == IF SetOrdersAttempts THEN {Runs \o InOrder}
                     ELSE {Runs \o InOrder, Runs \o Reversed}
         IN IF EndLocksParentFirst THEN {<<Cnt>> \o p : p \in base} ELSE base
    [] a = "silent" ->
         \* The reaper's batch of MoveRuns, fenced on the heartbeat it saw. Over a parent and the
         \* child it awaits, it takes the counter of the parent first, like the set move.
         LET base == IF SilenceLocksRunFirst THEN {Runs \o InOrder} ELSE {InOrder \o Runs}
         IN IF EndLocksParentFirst /\ SilenceLocksRunFirst THEN {<<Cnt>> \o p : p \in base} ELSE base
    [] a = "beat" ->
         \* BatchUpdateHeartbeat writes attempts and no run.
         IF BeatOrdered THEN {InOrder} ELSE {InOrder, Reversed}
    [] a = "lone" ->
         \* beatRuns of one run: a plain update of its open attempt.
         IF LoneBeatHoldsOne THEN {<<Att1>>, <<Att2>>} ELSE {InOrder, Reversed}
    [] a = "single" ->
         \* One move of one run that no parent awaits.
         {<<Run2, Att2>>}
    [] a = "ends" ->
         \* The statement that ends Run2 for its awaiting parent Run1 (runChildEndEffect).
         IF EndLocksParentFirst THEN {<<Cnt, Run2, Run1, Att2>>}
         ELSE {<<Run2, Cnt, Run1, Att2>>}
    [] a = "spawn" ->
         \* CountChildRunsForUpdate: the counter, then the parent the child is counted for.
         {<<Cnt, Run1>>}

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
  /\ taken \in [Actors -> 0..5]
  /\ done \in [Actors -> BOOLEAN]

\* Two writers never hold the same row.
Exclusive == \A a, b \in Actors : a # b => Held(a) \cap Held(b) = {}
=============================================================================
