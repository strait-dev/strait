---------------------------- MODULE LockSessions ----------------------------
(* A scheduler loop keeps one connection for its leader lock while it runs a
   pass, and the pass needs a second connection for its statements. This model
   asks whether loops can end up all holding the first and waiting for the
   second, and what happens when a pass asks for a second leader lock. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Loops,        \* the loops of one process
  LockSize,     \* connections of the lock session pool
  WorkSize,     \* connections of the background pool
  OwnLockPool,  \* FALSE: lock sessions come out of the background pool
  Nesting       \* TRUE: a pass may ask for a second leader lock

VARIABLE phase  \* idle, holding (the lock session), working (both),
                \* asking (for a second lock), nested (holds two)

vars == <<phase>>

Count(p) == Cardinality({l \in Loops : phase[l] = p})

SessionsHeld ==
  Count("holding") + Count("working") + Count("asking") + 2 * Count("nested")
WorkHeld == Count("working")

SessionFree ==
  IF OwnLockPool THEN SessionsHeld < LockSize
  ELSE SessionsHeld + WorkHeld < WorkSize

WorkFree ==
  IF OwnLockPool THEN WorkHeld < WorkSize
  ELSE SessionsHeld + WorkHeld < WorkSize

TypeOK == phase \in [Loops -> {"idle", "holding", "working", "asking", "nested"}]

Init == phase = [l \in Loops |-> "idle"]

TakeSession(l) ==
  /\ phase[l] = "idle"
  /\ SessionFree
  /\ phase' = [phase EXCEPT ![l] = "holding"]

TakeWork(l) ==
  /\ phase[l] = "holding"
  /\ WorkFree
  /\ phase' = [phase EXCEPT ![l] = "working"]

Finish(l) ==
  /\ phase[l] \in {"working", "nested"}
  /\ phase' = [phase EXCEPT ![l] = "idle"]

AskSecond(l) ==
  /\ Nesting
  /\ phase[l] = "working"
  /\ phase' = [phase EXCEPT ![l] = "asking"]

TakeSecond(l) ==
  /\ phase[l] = "asking"
  /\ SessionFree
  /\ phase' = [phase EXCEPT ![l] = "nested"]

Next ==
  \E l \in Loops :
    TakeSession(l) \/ TakeWork(l) \/ AskSecond(l) \/ TakeSecond(l) \/ Finish(l)

Spec == Init /\ [][Next]_vars
=============================================================================
