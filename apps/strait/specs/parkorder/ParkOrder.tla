----------------------------- MODULE ParkOrder -----------------------------
\* The park locks of two jobs, and who may hold both: transactions that free a
\* slot of each job in separate statements, in either order, and the claim's park,
\* which locks its jobs in id order. See README.md.
EXTENDS Naturals, Sequences

CONSTANTS
  Waiting,     \* parked runs of each job at the start
  InOrder,     \* TRUE: wait only for a job above every one locked so far
  Reconciler   \* TRUE: the ready-run reconciler releases

Jobs == {1, 2}
Freers == {"up", "down"}
Parker == "parker"
Txs == Freers \cup {Parker}
NoTx == "none"

Order == [t \in Txs |-> IF t = "down" THEN <<2, 1>> ELSE <<1, 2>>]

VARIABLES
  step,      \* the next job in Order[t]; 3 when only the commit is left
  done,      \* transactions that committed
  lock,      \* holder of each job's park lock
  top,       \* the highest job a transaction has waited for
  waiting,   \* parked runs not yet released
  room,      \* freed slots no release has given away
  skipped    \* jobs whose release a transaction passed over

vars == <<step, done, lock, top, waiting, room, skipped>>

Init ==
  /\ step = [t \in Txs |-> 1]
  /\ done = {}
  /\ lock = [j \in Jobs |-> NoTx]
  /\ top = [t \in Txs |-> 0]
  /\ waiting = [j \in Jobs |-> Waiting]
  /\ room = [j \in Jobs |-> 0]
  /\ skipped = [t \in Txs |-> {}]

Active(t) == t \notin done /\ step[t] <= 2
Next_(t) == Order[t][step[t]]

\* Whether t waits for the lock when it is taken, rather than passing over it.
Waits(t, j) == t = Parker \/ ~InOrder \/ j > top[t]

Min(a, b) == IF a < b THEN a ELSE b

\* The lock is free: take it, and for a transaction that freed a slot release
\* into that slot and any earlier one nobody released into.
Take(t) ==
  /\ Active(t)
  /\ LET j == Next_(t) IN
       /\ lock[j] \in {NoTx, t}
       /\ lock' = [lock EXCEPT ![j] = t]
       /\ top' = IF Waits(t, j) THEN [top EXCEPT ![t] = IF j > @ THEN j ELSE @] ELSE top
       /\ IF t = Parker
            THEN UNCHANGED <<waiting, room>>
            ELSE LET n == Min(waiting[j], room[j] + 1) IN
                   /\ waiting' = [waiting EXCEPT ![j] = @ - n]
                   /\ room' = [room EXCEPT ![j] = @ + 1 - n]
  /\ step' = [step EXCEPT ![t] = @ + 1]
  /\ UNCHANGED <<done, skipped>>

\* The lock is held and out of order: go on without releasing.
Skip(t) ==
  /\ Active(t)
  /\ LET j == Next_(t) IN
       /\ lock[j] \notin {NoTx, t}
       /\ ~Waits(t, j)
       /\ skipped' = [skipped EXCEPT ![t] = @ \cup {j}]
  /\ step' = [step EXCEPT ![t] = @ + 1]
  /\ UNCHANGED <<done, lock, top, waiting, room>>

Commit(t) ==
  /\ t \notin done
  /\ step[t] = 3
  /\ done' = done \cup {t}
  /\ lock' = [j \in Jobs |-> IF lock[j] = t THEN NoTx ELSE lock[j]]
  /\ room' = [j \in Jobs |-> IF j \in skipped[t] THEN room[j] + 1 ELSE room[j]]
  /\ UNCHANGED <<step, top, waiting, skipped>>

Reconcile(j) ==
  /\ Reconciler
  /\ lock[j] = NoTx
  /\ waiting[j] > 0
  /\ room[j] > 0
  /\ LET n == Min(waiting[j], room[j]) IN
       /\ waiting' = [waiting EXCEPT ![j] = @ - n]
       /\ room' = [room EXCEPT ![j] = @ - n]
  /\ UNCHANGED <<step, done, lock, top, skipped>>

Next ==
  \/ \E t \in Txs : Take(t) \/ Skip(t) \/ Commit(t)
  \/ \E j \in Jobs : Reconcile(j)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ step \in [Txs -> 1..3]
  /\ done \subseteq Txs
  /\ lock \in [Jobs -> Txs \cup {NoTx}]
  /\ top \in [Txs -> 0..2]
  /\ waiting \in [Jobs -> 0..Waiting]
  /\ skipped \in [Txs -> SUBSET Jobs]

\* The transaction t is blocked behind.
Behind(t) ==
  IF Active(t) /\ lock[Next_(t)] \notin {NoTx, t} /\ Waits(t, Next_(t))
    THEN {lock[Next_(t)]}
    ELSE {}

NoDeadlock ==
  \A t \in Txs :
    LET one == Behind(t)
        two == UNION {Behind(u) : u \in one}
        three == UNION {Behind(u) : u \in two}
    IN t \notin one \cup two \cup three

\* Once everything is over, no parked run is left beside a free slot.
NothingStranded ==
  (done = Txs /\ ~\E j \in Jobs : ENABLED Reconcile(j))
    => \A j \in Jobs : waiting[j] = 0 \/ room[j] = 0

=============================================================================
