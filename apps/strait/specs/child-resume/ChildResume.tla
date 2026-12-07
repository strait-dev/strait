----------------------------- MODULE ChildResume -----------------------------
(* A parent that waits on children it spawned, and possibly on an external event:
   which finished child may queue it again, and when. *)

CONSTANTS
    Children,     \* every child of the parent that finishes
    Awaited,      \* the children the parent spawned with await_completion
    External,     \* the parent also waits on an event from wait-for-event
    OwnWaitOnly,  \* a child closes only its own wait and queues the parent when none is open
    Locked        \* that transaction holds the parent's row

Ext == "ext"                       \* the wait opened by wait-for-event
Waits == IF External THEN Awaited \cup {Ext} ELSE Awaited
Free == "free"

VARIABLES
    parent,   \* "waiting" or "queued"
    wait,     \* per wait: "open" or "closed"
    child,    \* per child: "running" or "done"
    tx,       \* per child, what follows its end: "idle", "begun", "checked" or "done"
    others,   \* per child: another wait was open when its transaction looked
    lock,     \* Free, or the child whose transaction holds the parent's row
    early     \* a child queued the parent while it waited on something else

vars == <<parent, wait, child, tx, others, lock, early>>

Open == {w \in Waits : wait[w] = "open"}

Init ==
    /\ parent = "waiting"
    /\ wait = [w \in Waits |-> "open"]
    /\ child = [c \in Children |-> "running"]
    /\ tx = [c \in Children |-> "idle"]
    /\ others = [c \in Children |-> TRUE]
    /\ lock = Free
    /\ early = FALSE

\* The child's own move into a final state commits first.
Finish(c) ==
    /\ child[c] = "running"
    /\ child' = [child EXCEPT ![c] = "done"]
    /\ UNCHANGED <<parent, wait, tx, others, lock, early>>

\* store.ReceiveSpawnWait: lock the parent's row. A child with no open wait of its
\* own changes nothing.
Begin(c) ==
    /\ child[c] = "done"
    /\ tx[c] = "idle"
    /\ Locked => lock = Free
    /\ IF OwnWaitOnly /\ (c \notin Awaited \/ wait[c] # "open")
       THEN tx' = [tx EXCEPT ![c] = "done"] /\ UNCHANGED lock
       ELSE tx' = [tx EXCEPT ![c] = "begun"] /\ lock' = IF Locked THEN c ELSE lock
    /\ UNCHANGED <<parent, wait, child, others, early>>

\* Whether the parent still waits on anything else, read from committed rows. The
\* broken rule asks only whether every child has finished.
Check(c) ==
    /\ tx[c] = "begun"
    /\ others' = [others EXCEPT ![c] =
           IF OwnWaitOnly THEN Open \ {c} # {}
           ELSE \E d \in Children : child[d] # "done"]
    /\ tx' = [tx EXCEPT ![c] = "checked"]
    /\ UNCHANGED <<parent, wait, child, lock, early>>

\* The commit closes the child's own wait. A move to queued closes every wait left
\* (the run_wait_close effect of the move).
Commit(c) ==
    /\ tx[c] = "checked"
    /\ IF ~others[c] /\ parent = "waiting"
       THEN /\ parent' = "queued"
            /\ early' = (early \/ Open \ {c} # {})
            /\ wait' = [w \in Waits |-> "closed"]
       ELSE /\ wait' = [w \in Waits |-> IF w = c THEN "closed" ELSE wait[w]]
            /\ UNCHANGED <<parent, early>>
    /\ lock' = IF lock = c THEN Free ELSE lock
    /\ tx' = [tx EXCEPT ![c] = "done"]
    /\ UNCHANGED <<child, others>>

\* The external event arrives and queues the parent. Its move waits for the row.
Event ==
    /\ External
    /\ wait[Ext] = "open"
    /\ parent = "waiting"
    /\ Locked => lock = Free
    /\ parent' = "queued"
    /\ wait' = [w \in Waits |-> "closed"]
    /\ UNCHANGED <<child, tx, others, lock, early>>

Next ==
    \/ Event
    \/ \E c \in Children : Finish(c) \/ Begin(c) \/ Check(c) \/ Commit(c)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ parent \in {"waiting", "queued"}
    /\ wait \in [Waits -> {"open", "closed"}]
    /\ child \in [Children -> {"running", "done"}]
    /\ tx \in [Children -> {"idle", "begun", "checked", "done"}]
    /\ lock \in {Free} \cup Children

\* A child never queues a parent that waits on something else.
OnlyItsOwnWait == ~early

\* When every child is dealt with and nothing is open, the parent is queued: two
\* children finishing at once cannot each leave the resume to the other.
NotStuck ==
    ((\A c \in Children : tx[c] = "done") /\ Open = {}) => parent = "queued"
=============================================================================
