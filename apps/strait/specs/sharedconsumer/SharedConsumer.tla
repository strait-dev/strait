--------------------------- MODULE SharedConsumer ---------------------------
(* Several processes reading one PgQue consumer. next_batch locks the        *)
(* subscription row in the statement that joins it to the cursor's tick. A   *)
(* statement that waited for the lock rechecks the new row against the ticks *)
(* it read before waiting, and finds none when the cursor moved.             *)

EXTENDS Naturals

CONSTANTS
  Procs,
  MaxTick,    \* ticks the cursor can move through
  LockFirst   \* FALSE: no lock is taken before the joining statement

VARIABLES
  cursor,  \* the committed subscription.sub_last_tick
  holder,  \* who holds the subscription row lock, or "none"
  pc,      \* idle, waiting, locked, read or failed
  joined   \* the cursor each process's joining statement started with

vars == <<cursor, holder, pc, joined>>

TypeOK ==
  /\ cursor \in 1..MaxTick
  /\ holder \in Procs \cup {"none"}
  /\ pc \in [Procs -> {"idle", "waiting", "locked", "read", "failed"}]
  /\ joined \in [Procs -> 0..MaxTick]

Init ==
  /\ cursor = 1
  /\ holder = "none"
  /\ pc = [p \in Procs |-> "idle"]
  /\ joined = [p \in Procs |-> 0]

(* Without a lock first, the receive's first statement is the joining one,   *)
(* so its snapshot is taken before it waits.                                *)
Start(p) ==
  /\ pc[p] = "idle"
  /\ pc' = [pc EXCEPT ![p] = "waiting"]
  /\ joined' = [joined EXCEPT ![p] = IF LockFirst THEN 0 ELSE cursor]
  /\ UNCHANGED <<cursor, holder>>

(* With a lock first, the joining statement starts once the lock is held. *)
Lock(p) ==
  /\ pc[p] = "waiting" /\ holder = "none"
  /\ holder' = p
  /\ pc' = [pc EXCEPT ![p] = "locked"]
  /\ joined' = [joined EXCEPT ![p] = IF LockFirst THEN cursor ELSE @]
  /\ UNCHANGED cursor

Join(p) ==
  /\ pc[p] = "locked"
  /\ pc' = [pc EXCEPT ![p] = IF joined[p] = cursor THEN "read" ELSE "failed"]
  /\ UNCHANGED <<cursor, holder, joined>>

(* The transaction commits, having finished the batch or left it open. *)
Commit(p) ==
  /\ pc[p] \in {"read", "failed"}
  /\ holder' = "none"
  /\ pc' = [pc EXCEPT ![p] = "idle"]
  /\ \/ cursor < MaxTick /\ pc[p] = "read" /\ cursor' = cursor + 1
     \/ UNCHANGED cursor
  /\ UNCHANGED joined

Next == \E p \in Procs : Start(p) \/ Lock(p) \/ Join(p) \/ Commit(p)

Spec == Init /\ [][Next]_vars

(* No receive reports a corrupt queue. *)
NoCorruption == \A p \in Procs : pc[p] # "failed"
=============================================================================
