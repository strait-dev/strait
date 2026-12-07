----------------------------- MODULE UsageLease -----------------------------
(* One metered limit shared by a few nodes. A node leases a slice of what is
   left and spends it from memory; every spend is also written to the lease's
   row in the caller's transaction. Calls that find no slice take the exact path
   under the limit's advisory lock. Leases are flushed, returned, taken back for
   an exact decision, and reaped when they expire or their node dies. See
   README.md. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Nodes,           \* server processes
  Txs,             \* caller transactions, each admitting one unit
  NoOne,           \* the advisory lock is free, a transaction has no node
  Limit,           \* the limit of the window
  Tail,            \* the last stretch, which is never leased
  MaxSlice,        \* the most one refill grants
  MaxLeases,       \* lease rows ever created
  MaxCrashes,      \* node crashes
  StripeMustExist, \* a spend whose lease row is gone takes the exact path
  WaitInflight,    \* taking a lease back waits for transactions writing it
  Revoke,          \* the exact path takes leases back before it refuses
  RefillLocks,     \* a refill takes the limit's advisory lock
  DurableSpend     \* a spend is written in the caller's transaction

VARIABLES
  daily,        \* usage_daily
  leases,       \* usage_leases and their stripes: live, granted, consumed
  created,      \* lease rows created so far
  mem,          \* per node: the lease it spends from and what is left of it
  unflushed,    \* spends a node holds only in memory (the mutation)
  tx,           \* per transaction: step, node and lease
  lock,         \* the advisory lock of the limit
  committed,    \* spends of committed transactions: the truth
  falseRefusal, \* a call was refused although the limit had room
  crashes

vars == <<daily, leases, created, mem, unflushed, tx, lock, committed,
          falseRefusal, crashes>>

Ids == 1..MaxLeases
NoLease == [live |-> FALSE, granted |-> 0, consumed |-> 0]
Empty == [id |-> 0, bal |-> 0]
Fresh == [pc |-> "idle", node |-> NoOne, id |-> 0]

Min(a, b) == IF a < b THEN a ELSE b

RECURSIVE SumOver(_, _)
SumOver(f, S) ==
  IF S = {} THEN 0
  ELSE LET x == CHOOSE x \in S : TRUE IN f[x] + SumOver(f, S \ {x})

Live == {i \in Ids : leases[i].live}

(* What the counters say: usage_daily plus the unflushed lease rows. *)
Used == daily + SumOver([i \in Ids |-> leases[i].consumed], Live)

(* What is leased out and not yet written. *)
Reserved ==
  SumOver([i \in Ids |->
    IF leases[i].granted > leases[i].consumed
      THEN leases[i].granted - leases[i].consumed ELSE 0], Live)

(* Transactions holding an uncommitted write on a lease row. *)
Writing(i) == {t \in Txs : tx[t].pc = "written" /\ tx[t].id = i}

Init ==
  /\ daily = 0
  /\ leases = [i \in Ids |-> NoLease]
  /\ created = 0
  /\ mem = [n \in Nodes |-> Empty]
  /\ unflushed = [n \in Nodes |-> 0]
  /\ tx = [t \in Txs |-> Fresh]
  /\ lock = NoOne
  /\ committed = 0
  /\ falseRefusal = FALSE
  /\ crashes = 0

-----------------------------------------------------------------------------
(* usage.Service.Admit on a node. *)

(* Take one unit from the node's slice, in memory. *)
Take(t, n) ==
  /\ tx[t].pc = "idle"
  /\ mem[n].bal > 0
  /\ mem' = [mem EXCEPT ![n].bal = @ - 1]
  /\ tx' = [tx EXCEPT ![t] = [pc |-> "taken", node |-> n, id |-> mem[n].id]]
  /\ UNCHANGED <<daily, leases, created, unflushed, lock, committed, falseRefusal,
                 crashes>>

(* No slice, or not enough of one: the exact path. *)
GoExact(t, n) ==
  /\ tx[t].pc = "idle"
  /\ mem[n].bal = 0
  /\ tx' = [tx EXCEPT ![t] = [pc |-> "exact", node |-> n, id |-> 0]]
  /\ UNCHANGED <<daily, leases, created, mem, unflushed, lock, committed,
                 falseRefusal, crashes>>

(* Add the unit to the lease row in the caller's transaction. A row that is gone
   was taken back: forget the slice and decide exactly. *)
Write(t) ==
  /\ tx[t].pc = "taken"
  /\ LET i == tx[t].id
         n == tx[t].node
     IN
       IF ~DurableSpend
         THEN /\ tx' = [tx EXCEPT ![t].pc = "memoryOnly"]
              /\ UNCHANGED mem
         ELSE IF leases[i].live
                THEN /\ tx' = [tx EXCEPT ![t].pc = "written"]
                     /\ UNCHANGED mem
                ELSE IF StripeMustExist
                       THEN /\ tx' = [tx EXCEPT ![t].pc = "exact", ![t].id = 0]
                            /\ mem' = [mem EXCEPT ![n] =
                                         IF @.id = i THEN Empty ELSE @]
                       ELSE /\ tx' = [tx EXCEPT ![t].pc = "orphan"]
                            /\ UNCHANGED mem
  /\ UNCHANGED <<daily, leases, created, unflushed, lock, committed, falseRefusal,
                 crashes>>

(* The exact path: under the advisory lock, held until the caller commits. *)
ExactLock(t) ==
  /\ tx[t].pc = "exact" /\ lock = NoOne
  /\ lock' = t
  /\ tx' = [tx EXCEPT ![t].pc = "decide"]
  /\ UNCHANGED <<daily, leases, created, mem, unflushed, committed, falseRefusal,
                 crashes>>

(* Allow when the unit fits beside everything leased out. Refuse when it does
   not fit even without the leases. Otherwise take the leases back first. *)
ExactDecide(t) ==
  /\ tx[t].pc = "decide"
  /\ IF Used + Reserved + 1 <= Limit
       THEN /\ tx' = [tx EXCEPT ![t].pc = "adding"]
            /\ UNCHANGED <<lock, falseRefusal>>
       ELSE IF Used + 1 > Limit \/ ~Revoke
              THEN /\ tx' = [tx EXCEPT ![t].pc = "refused"]
                   /\ lock' = NoOne
                   /\ falseRefusal' = (falseRefusal \/ committed < Limit)
              ELSE /\ tx' = [tx EXCEPT ![t].pc = "revoking"]
                   /\ UNCHANGED <<lock, falseRefusal>>
  /\ UNCHANGED <<daily, leases, created, mem, unflushed, committed, crashes>>

(* Delete the rows of a lease, keeping what they counted. *)
TakeBack(S) ==
  /\ daily' = daily + SumOver([i \in Ids |-> leases[i].consumed], S)
  /\ leases' = [i \in Ids |-> IF i \in S THEN NoLease ELSE leases[i]]

ExactRevoke(t) ==
  /\ tx[t].pc = "revoking"
  /\ WaitInflight => \A i \in Live : Writing(i) = {}
  /\ TakeBack(Live)
  /\ tx' = [tx EXCEPT ![t].pc = "decide"]
  /\ UNCHANGED <<created, mem, unflushed, lock, committed, falseRefusal, crashes>>

-----------------------------------------------------------------------------
(* The caller's transaction ends. *)

Commit(t) ==
  /\ tx[t].pc \in {"written", "adding", "orphan", "memoryOnly"}
  /\ committed' = committed + 1
  /\ tx' = [tx EXCEPT ![t].pc = "done"]
  /\ lock' = IF lock = t THEN NoOne ELSE lock
  /\ IF tx[t].pc = "written" /\ leases[tx[t].id].live
       THEN leases' = [leases EXCEPT ![tx[t].id].consumed = @ + 1]
       ELSE UNCHANGED leases
  /\ daily' = IF tx[t].pc \in {"adding", "orphan"} THEN daily + 1 ELSE daily
  /\ unflushed' = IF tx[t].pc = "memoryOnly"
                    THEN [unflushed EXCEPT ![tx[t].node] = @ + 1] ELSE unflushed
  /\ UNCHANGED <<created, mem, falseRefusal, crashes>>

Rollback(t) ==
  /\ tx[t].pc \in {"taken", "written", "memoryOnly", "exact", "decide", "revoking",
                   "adding"}
  /\ tx' = [tx EXCEPT ![t].pc = "rolledback"]
  /\ lock' = IF lock = t THEN NoOne ELSE lock
  /\ UNCHANGED <<daily, leases, created, mem, unflushed, committed, falseRefusal,
                 crashes>>

-----------------------------------------------------------------------------
(* usage.Service.RunLeases. *)

Headroom ==
  IF Used + Reserved + Tail >= Limit THEN 0 ELSE Limit - Used - Reserved - Tail

(* Lease a slice of what is left, short of the last stretch: add it to the
   node's own lease, or open a new one. *)
Refill(n) ==
  /\ RefillLocks => lock = NoOne
  /\ Headroom > 0
  /\ LET slice == Min(Headroom, MaxSlice) IN
       IF mem[n].id # 0 /\ leases[mem[n].id].live
         THEN /\ leases' = [leases EXCEPT ![mem[n].id].granted = @ + slice]
              /\ mem' = [mem EXCEPT ![n].bal = @ + slice]
              /\ UNCHANGED created
         ELSE /\ created < MaxLeases
              /\ created' = created + 1
              /\ leases' = [leases EXCEPT ![created + 1] =
                              [live |-> TRUE, granted |-> slice, consumed |-> 0]]
              /\ mem' = [mem EXCEPT ![n] = [id |-> created + 1, bal |-> slice]]
  /\ UNCHANGED <<daily, unflushed, tx, lock, committed, falseRefusal, crashes>>

(* Move what a lease counted into usage_daily. *)
Flush(i) ==
  /\ leases[i].live /\ leases[i].consumed > 0
  /\ WaitInflight => Writing(i) = {}
  /\ daily' = daily + leases[i].consumed
  /\ leases' = [leases EXCEPT ![i].consumed = 0,
                              ![i].granted = IF @ > leases[i].consumed
                                               THEN @ - leases[i].consumed ELSE 0]
  /\ UNCHANGED <<created, mem, unflushed, tx, lock, committed, falseRefusal, crashes>>

(* The mutation's flush: what the node counted in memory. *)
FlushMemory(n) ==
  /\ unflushed[n] > 0
  /\ daily' = daily + unflushed[n]
  /\ unflushed' = [unflushed EXCEPT ![n] = 0]
  /\ LET i == mem[n].id IN
       IF i # 0 /\ leases[i].live
         THEN leases' = [leases EXCEPT ![i].granted =
                           IF @ > unflushed[n] THEN @ - unflushed[n] ELSE 0]
         ELSE UNCHANGED leases
  /\ UNCHANGED <<created, mem, tx, lock, committed, falseRefusal, crashes>>

(* Drain or an idle meter: stop spending first. Reap then takes the row back. *)
Release(n) ==
  /\ mem[n].id # 0
  /\ mem' = [mem EXCEPT ![n] = Empty]
  /\ UNCHANGED <<daily, leases, created, unflushed, tx, lock, committed,
                 falseRefusal, crashes>>

(* A lease is returned, or has expired. Expiry can pass under a node that is
   still spending, so no guard refers to the node. *)
Reap(i) ==
  /\ leases[i].live
  /\ WaitInflight => Writing(i) = {}
  /\ TakeBack({i})
  /\ UNCHANGED <<created, mem, unflushed, tx, lock, committed, falseRefusal, crashes>>

(* A node dies: its memory goes and its open transactions roll back. Its leases
   stay until they expire. *)
Crash(n) ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ mem' = [mem EXCEPT ![n] = Empty]
  /\ unflushed' = [unflushed EXCEPT ![n] = 0]
  /\ tx' = [t \in Txs |->
              IF tx[t].node = n /\ tx[t].pc \notin {"done", "refused"}
                THEN [tx[t] EXCEPT !.pc = "rolledback"] ELSE tx[t]]
  /\ lock' = IF lock # NoOne /\ tx[lock].node = n THEN NoOne ELSE lock
  /\ UNCHANGED <<daily, leases, created, committed, falseRefusal>>

Next ==
  \/ \E t \in Txs :
       \/ \E n \in Nodes : Take(t, n) \/ GoExact(t, n)
       \/ Write(t) \/ ExactLock(t) \/ ExactDecide(t) \/ ExactRevoke(t)
       \/ Commit(t) \/ Rollback(t)
  \/ \E n \in Nodes : Refill(n) \/ FlushMemory(n) \/ Release(n) \/ Crash(n)
  \/ \E i \in Ids : Flush(i) \/ Reap(i)

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Nodes) \cup Permutations(Txs)

-----------------------------------------------------------------------------

TypeOK ==
  /\ daily \in Nat
  /\ created \in 0..MaxLeases
  /\ lock \in Txs \cup {NoOne}
  /\ \A t \in Txs : tx[t].pc \in {"idle", "taken", "written", "orphan", "memoryOnly",
                                  "exact", "decide", "revoking", "adding", "done",
                                  "refused", "rolledback"}

(* Committed usage never passes the limit. *)
NeverExceeded == committed <= Limit

(* usage_daily plus the lease rows is exactly the committed usage. *)
CountedOnce == Used = committed

(* A call is refused only when the limit is used up. *)
NoFalseRefusal == ~falseRefusal

=============================================================================
