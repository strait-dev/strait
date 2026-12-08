------------------------------ MODULE RouteSetup ------------------------------
(***************************************************************************)
(* The setup of one queue route that a process has not cached, by callers  *)
(* that may hold a transaction, and so a connection of the pool the setup  *)
(* needs a second one from.                                               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    TxCallers,      \* enqueues and prepares made while a transaction is held
    OutsideCallers, \* prepares and claims made holding nothing
    PoolSize,
    Bounded         \* a transaction holder stops waiting and fails

Callers == TxCallers \cup OutsideCallers
NoOne == "none"

VARIABLES
    free,       \* idle connections of the pool
    lock,       \* who holds the route's setup lock
    configured, \* the process's cache says the route is set up
    pc

vars == <<free, lock, configured, pc>>

Init ==
    /\ free = PoolSize
    /\ lock = NoOne
    /\ configured = FALSE
    /\ pc = [c \in Callers |-> "start"]

\* A request or a worker pass opens its transaction.
Begin(c) ==
    /\ c \in TxCallers /\ pc[c] = "start"
    /\ free > 0
    /\ free' = free - 1
    /\ pc' = [pc EXCEPT ![c] = "wantRoute"]
    /\ UNCHANGED <<lock, configured>>

Arrive(c) ==
    /\ c \in OutsideCallers /\ pc[c] = "start"
    /\ pc' = [pc EXCEPT ![c] = "wantRoute"]
    /\ UNCHANGED <<free, lock, configured>>

\* ensureRouteCached finds the cache set: the transaction goes on and ends.
UseCached(c) ==
    /\ pc[c] = "wantRoute" /\ configured
    /\ free' = IF c \in TxCallers THEN free + 1 ELSE free
    /\ pc' = [pc EXCEPT ![c] = "done"]
    /\ UNCHANGED <<lock, configured>>

TakeLock(c) ==
    /\ pc[c] = "wantRoute" /\ ~configured
    /\ lock = NoOne
    /\ lock' = c
    /\ pc' = [pc EXCEPT ![c] = "wantConn"]
    /\ UNCHANGED <<free, configured>>

\* pool.Acquire for the setup statements.
Acquire(c) ==
    /\ pc[c] = "wantConn"
    /\ free > 0
    /\ free' = free - 1
    /\ pc' = [pc EXCEPT ![c] = "setup"]
    /\ UNCHANGED <<lock, configured>>

\* ensureRoute, then the connection and the lock are given back.
Setup(c) ==
    /\ pc[c] = "setup"
    /\ configured' = TRUE
    /\ free' = free + 1
    /\ lock' = NoOne
    /\ pc' = [pc EXCEPT ![c] = "wantRoute"]

\* routeTxWait passes: the caller gets UnpreparedRoutesError and rolls back,
\* which returns its connection.
GiveUp(c) ==
    /\ Bounded
    /\ c \in TxCallers
    /\ pc[c] \in {"wantRoute", "wantConn"}
    /\ ~configured
    /\ lock' = IF lock = c THEN NoOne ELSE lock
    /\ free' = free + 1
    /\ pc' = [pc EXCEPT ![c] = "rolledBack"]
    /\ UNCHANGED configured

\* After the rollback the caller, or the request's completion hook, sets the
\* route up holding nothing, as an outside caller does.
PrepareAfter(c) ==
    /\ pc[c] = "rolledBack"
    /\ lock = NoOne /\ ~configured /\ free > 0
    /\ lock' = c
    /\ free' = free - 1
    /\ pc' = [pc EXCEPT ![c] = "preparing"]
    /\ UNCHANGED configured

Prepared(c) ==
    /\ pc[c] = "preparing"
    /\ configured' = TRUE
    /\ free' = free + 1
    /\ lock' = NoOne
    /\ pc' = [pc EXCEPT ![c] = "done"]

AlreadyPrepared(c) ==
    /\ pc[c] = "rolledBack" /\ configured
    /\ pc' = [pc EXCEPT ![c] = "done"]
    /\ UNCHANGED <<free, lock, configured>>

Finished ==
    /\ \A c \in Callers : pc[c] = "done"
    /\ UNCHANGED vars

Next ==
    \/ \E c \in Callers :
        \/ Begin(c) \/ Arrive(c) \/ UseCached(c) \/ TakeLock(c) \/ Acquire(c)
        \/ Setup(c) \/ GiveUp(c) \/ PrepareAfter(c) \/ Prepared(c)
        \/ AlreadyPrepared(c)
    \/ Finished

Fairness ==
    \A c \in Callers :
        /\ WF_vars(Begin(c)) /\ WF_vars(Arrive(c)) /\ WF_vars(UseCached(c))
        /\ SF_vars(TakeLock(c)) /\ SF_vars(Acquire(c)) /\ WF_vars(Setup(c))
        /\ WF_vars(GiveUp(c)) /\ SF_vars(PrepareAfter(c)) /\ WF_vars(Prepared(c))
        /\ WF_vars(AlreadyPrepared(c))

Spec == Init /\ [][Next]_vars /\ Fairness

-------------------------------------------------------------------------------

TypeOK ==
    /\ free \in 0..PoolSize
    /\ lock \in Callers \cup {NoOne}
    /\ configured \in BOOLEAN
    /\ pc \in [Callers ->
        {"start", "wantRoute", "wantConn", "setup", "rolledBack", "preparing", "done"}]

Holds(c) ==
    (IF c \in TxCallers /\ pc[c] \in {"wantRoute", "wantConn", "setup"} THEN 1 ELSE 0)
    + (IF pc[c] \in {"setup", "preparing"} THEN 1 ELSE 0)

RECURSIVE Total(_)
Total(S) ==
    IF S = {} THEN 0
    ELSE LET c == CHOOSE c \in S : TRUE IN Holds(c) + Total(S \ {c})

NoLeak == free + Total(Callers) = PoolSize

\* Every caller ends, so no two wait for each other, and the route is set up.
EveryoneFinishes == <>(\A c \in Callers : pc[c] = "done")
RouteGetsSetUp == <>configured

===============================================================================
