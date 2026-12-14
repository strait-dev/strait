----------------------------- MODULE PathPools -----------------------------
(* Work of three paths (API requests, triggers, timers) takes connections. This
   model asks whether a path whose pool is full can stop another path, and
   whether work that needs a second connection can make the paths wait for each
   other for ever. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Work,      \* units of work: requests and scheduler passes
  Api, Trigger, Timer,  \* which work belongs to which path; a partition of Work
  Size,      \* connections of each pool
  OwnPools,  \* FALSE: triggers use the API pool
  Crossing   \* TRUE: API and trigger work may ask the other's pool for a second
             \* connection while it holds its own

VARIABLE phase  \* idle, holding (one connection of its own pool),
                \* asking (holds one, waits for one of the other pool), both

vars == <<phase>>

PoolOf(w) ==
  CASE w \in Timer -> "timer"
    [] w \in Trigger /\ OwnPools -> "trigger"
    [] OTHER -> "api"

\* The pool a unit of work asks for its second connection.
OtherPool(w) == IF PoolOf(w) = "api" THEN "trigger" ELSE "api"

Pools == {"api", "trigger", "timer"}

Held(p) ==
  Cardinality({w \in Work : phase[w] # "idle" /\ PoolOf(w) = p})
  + Cardinality({w \in Work : phase[w] = "both" /\ OtherPool(w) = p})

Free(p) == Held(p) < Size

TypeOK ==
  /\ phase \in [Work -> {"idle", "holding", "asking", "both"}]
  /\ \A p \in Pools : Held(p) <= Size

Init == phase = [w \in Work |-> "idle"]

Take(w) ==
  /\ phase[w] = "idle"
  /\ Free(PoolOf(w))
  /\ phase' = [phase EXCEPT ![w] = "holding"]

Ask(w) ==
  /\ Crossing
  /\ w \notin Timer
  /\ phase[w] = "holding"
  /\ phase' = [phase EXCEPT ![w] = "asking"]

TakeSecond(w) ==
  /\ phase[w] = "asking"
  /\ Free(OtherPool(w))
  /\ phase' = [phase EXCEPT ![w] = "both"]

Finish(w) ==
  /\ phase[w] \in {"holding", "both"}
  /\ phase' = [phase EXCEPT ![w] = "idle"]

Next == \E w \in Work : Take(w) \/ Ask(w) \/ TakeSecond(w) \/ Finish(w)

Spec == Init /\ [][Next]_vars

(* A path with no work in flight can always start some: only its own work can
   fill its pool. *)
Idle(path) == \A w \in path : phase[w] = "idle"
FullPoolStopsOnlyItsPath ==
  \A path \in {Api, Trigger, Timer} :
    Idle(path) => \A w \in path : Free(PoolOf(w))

(* Not every connection of the API and the trigger pool is held by work that
   waits for one of the other: nobody there would ever give one back. The
   checker's own deadlock test does not see it, because the timers go on. *)
NoPathsWaitForEachOther ==
  ~ /\ ~Free("api")
    /\ ~Free("trigger")
    /\ \A w \in Api \cup Trigger : phase[w] \in {"idle", "asking"}
=============================================================================
