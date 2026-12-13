-------------------------- MODULE DeadLetterTrim --------------------------
(* One job's dead-letter queue under drop_oldest, with movers that each      *)
(* dead-letter some runs and hide the oldest ones past the cap. A mover can  *)
(* be killed between any two statements.                                     *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Movers,
  Cap,
  \* The trim commits with the move.
  SameTransaction,
  \* A mover takes the project's trim lock before it counts.
  ScopeLock

\* Dead letters are numbered by age: a smaller number is older. The queue
\* starts with room for one more, and each mover brings one.
Old == 1..(Cap - 1)
Entrant(m) == Cap + m

VARIABLES
  queue,   \* committed visible dead letters
  pc,      \* where each mover is
  excess,  \* whether each mover found the queue over the cap
  holder   \* who holds the trim lock

vars == <<queue, pc, excess, holder>>

Init ==
  /\ queue = Old
  /\ pc = [m \in Movers |-> "move"]
  /\ excess = [m \in Movers |-> FALSE]
  /\ holder = {}

\* The move statement. In one transaction its row stays private to the mover.
Move(m) ==
  /\ pc[m] = "move"
  /\ queue' = IF SameTransaction THEN queue ELSE queue \cup {Entrant(m)}
  /\ pc' = [pc EXCEPT ![m] = "lock"]
  /\ UNCHANGED <<excess, holder>>

Lock(m) ==
  /\ pc[m] = "lock"
  /\ ScopeLock => holder = {}
  /\ holder' = IF ScopeLock THEN {m} ELSE holder
  /\ pc' = [pc EXCEPT ![m] = "trim"]
  /\ UNCHANGED <<queue, excess>>

\* What a statement of m sees: what is committed, and its own uncommitted row.
Seen(m) == queue \cup {Entrant(m)}

Min(s) == CHOOSE x \in s : \A y \in s : x <= y

\* The trim counts what it sees and hides one when that is over the cap.
Trim(m) ==
  /\ pc[m] = "trim"
  /\ excess' = [excess EXCEPT ![m] = Cardinality(Seen(m)) > Cap]
  /\ pc' = [pc EXCEPT ![m] = "commit"]
  /\ UNCHANGED <<queue, holder>>

\* A row another transaction hid first is passed over for the next oldest, so
\* movers that agree on the excess never hide the same row.
Commit(m) ==
  /\ pc[m] = "commit"
  /\ queue' = IF excess[m] THEN Seen(m) \ {Min(Seen(m))} ELSE Seen(m)
  /\ holder' = holder \ {m}
  /\ pc' = [pc EXCEPT ![m] = "done"]
  /\ UNCHANGED excess

\* SIGKILL: Postgres rolls back what was not committed and drops the lock.
Crash(m) ==
  /\ pc[m] \in {"lock", "trim", "commit"}
  /\ holder' = holder \ {m}
  /\ pc' = [pc EXCEPT ![m] = "dead"]
  /\ UNCHANGED <<queue, excess>>

Finished == (\A m \in Movers : pc[m] \in {"done", "dead"}) /\ UNCHANGED vars

Next == Finished \/ \E m \in Movers : Move(m) \/ Lock(m) \/ Trim(m) \/ Commit(m) \/ Crash(m)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ queue \subseteq 1..(Cap + Cardinality(Movers))
  /\ pc \in [Movers -> {"move", "lock", "trim", "commit", "done", "dead"}]

\* No committed state, whatever was killed, holds more than the cap.
WithinCap == Cardinality(queue) <= Cap

\* The trim hides no more than the cap needs.
HidesNoMore == Cardinality(queue) >= Cardinality(Old)
=============================================================================
