-------------------------- MODULE UsageAdmitOrder --------------------------
(* The locks of two caller transactions that each admit runs on the limits of a few
   projects. An admission spends the node's lease (it locks a shard row of the lease) or
   decides exactly (it takes the limit's advisory lock and, when the unit fits only without
   the leases, takes them back, which locks the same shard row). Both locks last until the
   transaction ends. UsageLease has one admission in a transaction, so it cannot see the
   order in which one transaction takes its locks. See README.md. *)
EXTENDS Naturals, Sequences

CONSTANTS
  Txs,
  NoOne,
  Projects,     \* projects a transaction admits runs of, as 1..n
  Admits,       \* admissions of one transaction on each project
  Sorted,       \* every transaction takes its projects in one order
  LockFirst     \* a transaction takes a limit's advisory lock before its first spend on it

VARIABLES
  order,        \* the order in which a transaction takes its projects
  at,           \* the project it is on, as an index of its order
  left,         \* admissions it still has to make on that project
  pc,           \* what it is doing
  advisory,     \* who holds the advisory lock of each project's limit
  shard         \* who holds the shard row of each project's lease

vars == <<order, at, left, pc, advisory, shard>>

N == Len(Projects)
Numbers == 1..N
(* Values of Projects for the configurations. *)
One == <<1>>
Two == <<1, 2>>

Reversed == [i \in Numbers |-> Projects[N + 1 - i]]

Start == IF LockFirst THEN "ahead" ELSE "ready"

Init ==
  /\ order \in [Txs -> IF Sorted THEN {Projects} ELSE {Projects, Reversed}]
  /\ at = [t \in Txs |-> 1]
  /\ left = [t \in Txs |-> Admits]
  /\ pc = [t \in Txs |-> Start]
  /\ advisory = [p \in Numbers |-> NoOne]
  /\ shard = [p \in Numbers |-> NoOne]

On(t) == order[t][at[t]]

Go(t, to) == pc' = [pc EXCEPT ![t] = to]

(* The admission is made: the transaction goes on to its next one. *)
Admitted(t) ==
  IF left[t] > 1
    THEN left' = [left EXCEPT ![t] = @ - 1] /\ Go(t, "ready") /\ UNCHANGED at
    ELSE IF at[t] < N
      THEN at' = [at EXCEPT ![t] = @ + 1] /\ left' = [left EXCEPT ![t] = Admits] /\ Go(t, Start)
      ELSE Go(t, "commit") /\ UNCHANGED <<at, left>>

(* Not in the code: the lock ahead of the first spend. *)
LockAhead(t) ==
  /\ pc[t] = "ahead" /\ advisory[On(t)] \in {NoOne, t}
  /\ advisory' = [advisory EXCEPT ![On(t)] = t]
  /\ Go(t, "ready")
  /\ UNCHANGED <<order, at, left, shard>>

(* Whether the node's slice covers the unit. *)
Choose(t) ==
  /\ pc[t] = "ready"
  /\ Go(t, "spend") \/ Go(t, "lock")
  /\ UNCHANGED <<order, at, left, advisory, shard>>

(* store.Queries.SpendUsageLease. *)
Spend(t) ==
  /\ pc[t] = "spend" /\ shard[On(t)] \in {NoOne, t}
  /\ shard' = [shard EXCEPT ![On(t)] = t]
  /\ Admitted(t)
  /\ UNCHANGED <<order, advisory>>

(* usage.Service.lockAndCount. It takes the leases back only when the unit needs them. *)
Exact(t) ==
  /\ pc[t] = "lock" /\ advisory[On(t)] \in {NoOne, t}
  /\ advisory' = [advisory EXCEPT ![On(t)] = t]
  /\ \/ Go(t, "revoke") /\ UNCHANGED <<at, left>>
     \/ Admitted(t)
  /\ UNCHANGED <<order, shard>>

(* store.Queries.RevokeUsageLeases: waits for the transactions writing the shard. *)
Revoke(t) ==
  /\ pc[t] = "revoke" /\ shard[On(t)] \in {NoOne, t}
  /\ shard' = [shard EXCEPT ![On(t)] = t]
  /\ Admitted(t)
  /\ UNCHANGED <<order, advisory>>

Commit(t) ==
  /\ pc[t] = "commit"
  /\ Go(t, "done")
  /\ advisory' = [p \in Numbers |-> IF advisory[p] = t THEN NoOne ELSE advisory[p]]
  /\ shard' = [p \in Numbers |-> IF shard[p] = t THEN NoOne ELSE shard[p]]
  /\ UNCHANGED <<order, at, left>>

Done == \A t \in Txs : pc[t] = "done"

Next ==
  \/ \E t \in Txs : LockAhead(t) \/ Choose(t) \/ Spend(t) \/ Exact(t) \/ Revoke(t) \/ Commit(t)
  \/ Done /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ at \in [Txs -> Numbers]
  /\ left \in [Txs -> 1..Admits]
  /\ pc \in [Txs -> {"ahead", "ready", "spend", "lock", "revoke", "commit", "done"}]
  /\ advisory \in [Numbers -> Txs \cup {NoOne}]
  /\ shard \in [Numbers -> Txs \cup {NoOne}]

(* The lock t needs for its next step is held by u. *)
WaitsFor(t, u) ==
  \/ pc[t] \in {"ahead", "lock"} /\ advisory[On(t)] = u
  \/ pc[t] \in {"spend", "revoke"} /\ shard[On(t)] = u

(* No two transactions wait for each other, which Postgres ends with 40P01. *)
NoCycle == ~ \E t, u \in Txs : t # u /\ WaitsFor(t, u) /\ WaitsFor(u, t)

=============================================================================
