--------------------------- MODULE WaitLockOrder ---------------------------
(* The row locks of the transactions that close an event wait of a job run: each
   takes the run and the wait, and holds both until it commits. *)
EXTENDS Naturals, Sequences

CONSTANTS
    RunFirst  \* a sent event locks the run before its wait, as every other writer does

\* send: store.LockRunsOfEventWaits, then store.ReceiveEvents. report: end_awaited_child.
\* timeout: TimerDriver.timeOutWaits (store.LockRunsOfEventWaits, then store.TimeOutEventWaits).
Txs == {"send", "report", "timeout"}
Rows == {"run", "wait"}
Free == "free"

Order(t) ==
    IF t = "send" /\ ~RunFirst THEN <<"wait", "run">> ELSE <<"run", "wait">>

VARIABLES
    holder,  \* per row: Free or the transaction that locked it
    taken    \* per transaction: the locks it holds, 3 once committed

vars == <<holder, taken>>

Init ==
    /\ holder = [r \in Rows |-> Free]
    /\ taken = [t \in Txs |-> 0]

Take(t) ==
    /\ taken[t] < 2
    /\ holder[Order(t)[taken[t] + 1]] = Free
    /\ holder' = [holder EXCEPT ![Order(t)[taken[t] + 1]] = t]
    /\ taken' = [taken EXCEPT ![t] = @ + 1]

Commit(t) ==
    /\ taken[t] = 2
    /\ holder' = [r \in Rows |-> IF holder[r] = t THEN Free ELSE holder[r]]
    /\ taken' = [taken EXCEPT ![t] = 3]

Done == (\A t \in Txs : taken[t] = 3) /\ UNCHANGED vars

Next == Done \/ \E t \in Txs : Take(t) \/ Commit(t)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ holder \in [Rows -> Txs \cup {Free}]
    /\ taken \in [Txs -> 0..3]
=============================================================================
