----------------------------- MODULE SpawnWait -----------------------------
(* Runs that wait on a child they spawned: the spawn that takes a place under the
   project's event trigger limit, the resume when the children finish, and the
   timer that times out a wait whose event never came. The code expires a wait in
   one transaction that holds the run; `reaper` splits it into three steps, which
   allows more interleavings than the code has. *)
EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
    Parents,        \* the runs of one project that spawn and await a child
    Limit,          \* the project's event_triggers limit
    CloseOnResume,  \* a move back to the queue cancels the wait in the same statement
    MarkOnlyOpen,   \* a trigger is marked only while it is still waiting
    HeldOnly,       \* only a run that is still waiting is timed out
    Locked,         \* the limit's count and the insert hold the project's lock
    OneCommit       \* the wait is marked and the run ended in one transaction

Free == "free"

VARIABLES
    run,        \* "running", "waiting", "queued" or "timed_out"
    trig,       \* "none", "waiting", "canceled" or "timed_out"
    expired,    \* the trigger's expiry has passed
    reaper,     \* the timer leader's progress on a trigger: "idle", "listed" or "marked"
    spawn,      \* per run: "idle", "locked", "admitted" or "done"
    lock,       \* Free, or the run whose spawn holds the limit lock
    resumed,    \* the run was queued again by its children
    reopened    \* the expiry overwrote a trigger that was already closed

vars == <<run, trig, expired, reaper, spawn, lock, resumed, reopened>>

Open == {p \in Parents : trig[p] = "waiting"}

Init ==
    /\ run = [p \in Parents |-> "running"]
    /\ trig = [p \in Parents |-> "none"]
    /\ expired = [p \in Parents |-> FALSE]
    /\ reaper = [p \in Parents |-> "idle"]
    /\ spawn = [p \in Parents |-> "idle"]
    /\ lock = Free
    /\ resumed = [p \in Parents |-> FALSE]
    /\ reopened = FALSE

\* usage.Service.AdmitResource: the advisory lock on the project and resource.
Lock(p) ==
    /\ spawn[p] = "idle"
    /\ Locked => lock = Free
    /\ lock' = IF Locked THEN p ELSE lock
    /\ spawn' = [spawn EXCEPT ![p] = "locked"]
    /\ UNCHANGED <<run, trig, expired, reaper, resumed, reopened>>

\* The count, in a statement of its own after the lock. At the limit the whole
\* spawn rolls back.
Count(p) ==
    /\ spawn[p] = "locked"
    /\ IF Cardinality(Open) < Limit
       THEN /\ spawn' = [spawn EXCEPT ![p] = "admitted"]
            /\ UNCHANGED lock
       ELSE /\ spawn' = [spawn EXCEPT ![p] = "done"]
            /\ lock' = IF lock = p THEN Free ELSE lock
    /\ UNCHANGED <<run, trig, expired, reaper, resumed, reopened>>

\* Server.enqueueAwaitedForSDKRun commits: the parent waits, the child exists,
\* the trigger is open, and the lock is released.
Commit(p) ==
    /\ spawn[p] = "admitted"
    /\ run' = [run EXCEPT ![p] = "waiting"]
    /\ trig' = [trig EXCEPT ![p] = "waiting"]
    /\ spawn' = [spawn EXCEPT ![p] = "done"]
    /\ lock' = IF lock = p THEN Free ELSE lock
    /\ UNCHANGED <<expired, reaper, resumed, reopened>>

Expire(p) ==
    /\ trig[p] = "waiting"
    /\ ~expired[p]
    /\ expired' = [expired EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<run, trig, reaper, spawn, lock, resumed, reopened>>

\* The resumed CTE of store.RunMoveEffects, and every other move from waiting to queued.
\* The close is the run_wait_close effect of the same statement.
Resume(p) ==
    /\ run[p] = "waiting"
    /\ run' = [run EXCEPT ![p] = "queued"]
    /\ resumed' = [resumed EXCEPT ![p] = TRUE]
    /\ trig' = IF CloseOnResume /\ trig[p] = "waiting"
               THEN [trig EXCEPT ![p] = "canceled"]
               ELSE trig
    /\ UNCHANGED <<expired, reaper, spawn, lock, reopened>>

Claim(p) ==
    /\ run[p] = "queued"
    /\ run' = [run EXCEPT ![p] = "running"]
    /\ UNCHANGED <<trig, expired, reaper, spawn, lock, resumed, reopened>>

\* store.TakeDueTimers: the timer leader takes the wait's due timer.
List(p) ==
    /\ reaper[p] = "idle"
    /\ trig[p] = "waiting"
    /\ expired[p]
    /\ reaper' = [reaper EXCEPT ![p] = "listed"]
    /\ UNCHANGED <<run, trig, expired, spawn, lock, resumed, reopened>>

Ended(p) ==
    IF run[p] = "waiting" \/ (~HeldOnly /\ run[p] # "timed_out")
    THEN [run EXCEPT ![p] = "timed_out"]
    ELSE run

\* TimerDriver.timeOutWaits: the write of "timed_out" on the trigger, later in the same
\* pass. With OneCommit it ends the run in the same transaction, under the run's row
\* lock.
Mark(p) ==
    /\ reaper[p] = "listed"
    /\ IF MarkOnlyOpen /\ trig[p] # "waiting"
       THEN /\ reaper' = [reaper EXCEPT ![p] = "idle"]
            /\ UNCHANGED <<run, trig, reopened>>
       ELSE /\ trig' = [trig EXCEPT ![p] = "timed_out"]
            /\ reopened' = (reopened \/ trig[p] # "waiting")
            /\ reaper' = [reaper EXCEPT ![p] = IF OneCommit THEN "idle" ELSE "marked"]
            /\ run' = IF OneCommit THEN Ended(p) ELSE run
    /\ UNCHANGED <<expired, spawn, lock, resumed>>

\* Without OneCommit: the read of the run and its compare-and-set to timed_out, in
\* a transaction of their own.
TimeOut(p) ==
    /\ reaper[p] = "marked"
    /\ reaper' = [reaper EXCEPT ![p] = "idle"]
    /\ run' = Ended(p)
    /\ UNCHANGED <<trig, expired, spawn, lock, resumed, reopened>>

\* The process dies between two transactions of a pass and forgets what it listed.
Crash(p) ==
    /\ reaper[p] # "idle"
    /\ reaper' = [reaper EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<run, trig, expired, spawn, lock, resumed, reopened>>

Next ==
    \E p \in Parents :
        \/ Lock(p) \/ Count(p) \/ Commit(p)
        \/ Expire(p) \/ Resume(p) \/ Claim(p)
        \/ List(p) \/ Mark(p) \/ TimeOut(p) \/ Crash(p)

Spec == Init /\ [][Next]_vars

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
RunMovesLegal == [][\A p \in Parents : RunStep(run[p], run'[p])]_vars

TypeOK ==
    /\ run \in [Parents -> {"running", "waiting", "queued", "timed_out"}]
    /\ trig \in [Parents -> {"none", "waiting", "canceled", "timed_out"}]
    /\ reaper \in [Parents -> {"idle", "listed", "marked"}]
    /\ spawn \in [Parents -> {"idle", "locked", "admitted", "done"}]
    /\ lock \in Parents \cup {Free}

\* A run that is queued or running again is waiting on nothing.
NoOpenWaitAfterResume ==
    \A p \in Parents : run[p] \in {"queued", "running"} => trig[p] # "waiting"

\* A run its children resumed is never ended by the wait that is over.
ResumedNotTimedOut == \A p \in Parents : resumed[p] => run[p] # "timed_out"

ClosedStaysClosed == ~reopened

LimitHeld == Cardinality(Open) <= Limit

\* A run left waiting on a timed out wait still has a pass that is about to end it:
\* nothing else would ever move it.
NotStranded ==
    \A p \in Parents :
        (trig[p] = "timed_out" /\ run[p] = "waiting") => reaper[p] = "marked"
=============================================================================
