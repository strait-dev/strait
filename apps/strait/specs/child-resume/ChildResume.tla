----------------------------- MODULE ChildResume -----------------------------
(* A parent that waits on children it spawned, and possibly on an external event:
   which finished child may queue it again, and when. Also the reaper's repair of a
   received event that never queued the parent. *)
EXTENDS Naturals, RunFSM

CONSTANTS
    Children,     \* every child of the parent that finishes
    Awaited,      \* the children the parent spawned with await_completion
    External,     \* the parent also waits on an event from wait-for-event
    OwnWaitOnly,  \* a child closes only its own wait and queues the parent when none is open
    Locked,       \* that transaction holds the parent's row
    Sweepers,     \* repair passes that may run over the same received event
    MaxStarts,    \* how many times the parent may be started
    AtomicResume, \* a sent event marks its wait and queues the parent in one transaction
    LostResume,   \* some writer marks the wait received and never queues the parent
    SweepLocks,   \* the repair re-reads the wait and the parent under the parent's row lock
    SameStart,    \* the repair acts only on the start that opened the wait
    LoseTell      \* a finished child may never tell its parent: the process dies after the
                  \* child's final commit, or the child ended by a path that does not tell

Ext == "ext"                       \* the wait opened by wait-for-event
Waits == IF External THEN Awaited \cup {Ext} ELSE Awaited
Free == "free"

VARIABLES
    parent,   \* "waiting", "queued" or "running"
    wait,     \* per wait: "open", "received" or "closed"
    child,    \* per child: "running" or "done"
    tx,       \* per child, what follows its end: "idle", "begun", "checked" or "done"
    others,   \* per child: another wait was open when its transaction looked
    lock,     \* Free, or the child whose transaction holds the parent's row
    early,    \* the parent was queued while it waited on something else
    start,    \* the start the parent is on; the waits above were opened by start 1
    later,    \* a later start waits on an event of its own
    sent,     \* the send of the external event: "no", "marked" or "done"
    swept     \* per repair pass: "idle", "listed" or "done"

vars == <<parent, wait, child, tx, others, lock, early, start, later, sent, swept>>
repair == <<start, later, sent, swept>>

Open == {w \in Waits : wait[w] = "open"}

Init ==
    /\ parent = "waiting"
    /\ wait = [w \in Waits |-> "open"]
    /\ child = [c \in Children |-> "running"]
    /\ tx = [c \in Children |-> "idle"]
    /\ others = [c \in Children |-> TRUE]
    /\ lock = Free
    /\ early = FALSE
    /\ start = 1
    /\ later = FALSE
    /\ sent = "no"
    /\ swept = [s \in Sweepers |-> "idle"]

\* The child's own move into a final state commits first.
Finish(c) ==
    /\ child[c] = "running"
    /\ child' = [child EXCEPT ![c] = "done"]
    /\ UNCHANGED <<parent, wait, tx, others, lock, early, repair>>

\* The tell never happens: the child's end commits and nothing resumes the parent. The
\* code before the end and the resume became one statement called store.ReceiveSpawnWait only
\* from the SDK handlers, so a child that the executor, the worker plane or the reaper ended
\* told nobody, and neither did one whose process died between its final commit and the call.
\* The statement that ends a child now carries the resume, so no path has this step.
Forget(c) ==
    /\ LoseTell
    /\ child[c] = "done" /\ tx[c] = "idle"
    /\ tx' = [tx EXCEPT ![c] = "done"]
    /\ UNCHANGED <<parent, wait, child, others, lock, early, repair>>

\* The statement that ends the child: lock the parent's row. A child with no open wait of its
\* own changes nothing.
Begin(c) ==
    /\ child[c] = "done"
    /\ tx[c] = "idle"
    /\ Locked => lock = Free
    /\ IF OwnWaitOnly /\ (c \notin Awaited \/ wait[c] # "open")
       THEN tx' = [tx EXCEPT ![c] = "done"] /\ UNCHANGED lock
       ELSE tx' = [tx EXCEPT ![c] = "begun"] /\ lock' = IF Locked THEN c ELSE lock
    /\ UNCHANGED <<parent, wait, child, others, early, repair>>

\* Whether the parent still waits on anything else, read from committed rows. The
\* broken rule asks only whether every child has finished.
Check(c) ==
    /\ tx[c] = "begun"
    /\ others' = [others EXCEPT ![c] =
           IF OwnWaitOnly THEN Open \ {c} # {}
           ELSE \E d \in Children : child[d] # "done"]
    /\ tx' = [tx EXCEPT ![c] = "checked"]
    /\ UNCHANGED <<parent, wait, child, lock, early, repair>>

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
    /\ UNCHANGED <<child, others, repair>>

Resumed == [w \in Waits |-> IF w = Ext THEN "received" ELSE "closed"]

\* The external event is sent (store.ReceiveEvents, then store.MoveRuns). Its move waits for
\* the row. Without AtomicResume the mark commits alone and SendQueue follows.
Send ==
    /\ External
    /\ wait[Ext] = "open"
    /\ sent = "no"
    /\ parent = "waiting"
    /\ Locked => lock = Free
    /\ IF AtomicResume
       THEN /\ parent' = "queued"
            /\ wait' = Resumed
            /\ sent' = "done"
       ELSE /\ wait' = [wait EXCEPT ![Ext] = "received"]
            /\ sent' = "marked"
            /\ UNCHANGED parent
    /\ UNCHANGED <<child, tx, others, lock, early, start, later, swept>>

\* The second transaction of a send in two steps: it queues whatever waits now. It
\* may also never happen.
SendQueue ==
    /\ sent = "marked"
    /\ sent' = "done"
    /\ \/ /\ parent = "waiting"
          /\ parent' = "queued"
          /\ early' = (early \/ later)
       \/ UNCHANGED <<parent, early>>
    /\ UNCHANGED <<wait, child, tx, others, lock, start, later, swept>>

\* A received wait that queued nobody, which is what the repair is for.
Lose ==
    /\ LostResume
    /\ External
    /\ wait[Ext] = "open"
    /\ sent = "no"
    /\ wait' = [wait EXCEPT ![Ext] = "received"]
    /\ sent' = "done"
    /\ UNCHANGED <<parent, child, tx, others, lock, early, start, later, swept>>

\* A worker claims the queued parent again.
Claim ==
    /\ parent = "queued"
    /\ start < MaxStarts
    /\ parent' = "running"
    /\ start' = start + 1
    /\ UNCHANGED <<wait, child, tx, others, lock, early, later, sent, swept>>

\* The later start waits on something of its own: another event, or a snooze.
WaitAgain ==
    /\ parent = "running"
    /\ parent' = "waiting"
    /\ later' = TRUE
    /\ UNCHANGED <<wait, child, tx, others, lock, early, start, sent, swept>>

Stale ==
    /\ External
    /\ wait[Ext] = "received"
    /\ parent = "waiting"
    /\ SameStart => start = 1

\* store.ListReceivedEventTriggersWithStaleSteps.
SweepList(s) ==
    /\ swept[s] = "idle"
    /\ Stale
    /\ swept' = [swept EXCEPT ![s] = "listed"]
    /\ UNCHANGED <<parent, wait, child, tx, others, lock, early, start, later, sent>>

\* store.ResumeFromReceivedWait: one transaction under the parent's row lock. The
\* broken rule moves on what the list saw, checking only that the parent waits.
SweepQueue(s) ==
    /\ swept[s] = "listed"
    /\ swept' = [swept EXCEPT ![s] = "done"]
    /\ IF (SweepLocks => Stale) /\ parent = "waiting"
       THEN /\ parent' = "queued"
            /\ early' = (early \/ later)
       ELSE UNCHANGED <<parent, early>>
    /\ UNCHANGED <<wait, child, tx, others, lock, start, later, sent>>

Next ==
    \/ Send \/ SendQueue \/ Lose \/ Claim \/ WaitAgain
    \/ \E s \in Sweepers : SweepList(s) \/ SweepQueue(s)
    \/ \E c \in Children : Finish(c) \/ Begin(c) \/ Check(c) \/ Commit(c) \/ Forget(c)

Spec == Init /\ [][Next]_vars

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
RunMovesLegal == [][RunStep(parent, parent')]_vars

TypeOK ==
    /\ parent \in {"waiting", "queued", "running"}
    /\ wait \in [Waits -> {"open", "received", "closed"}]
    /\ child \in [Children -> {"running", "done"}]
    /\ tx \in [Children -> {"idle", "begun", "checked", "done"}]
    /\ lock \in {Free} \cup Children
    /\ start \in 1..MaxStarts
    /\ sent \in {"no", "marked", "done"}
    /\ swept \in [Sweepers -> {"idle", "listed", "done"}]

\* Nothing queues a parent that waits on something else: not another child, not a
\* late send, not a repair pass.
NoEarlyResume == ~early

\* When every child is dealt with and nothing is open, the parent is queued: two
\* children finishing at once cannot each leave the resume to the other.
\* When every awaited child has ended and been dealt with and the parent waits on nothing
\* else, the parent is not left waiting.
AwaitedEndResumes ==
    ((\A c \in Awaited : child[c] = "done" /\ tx[c] = "done") /\ ~External) => parent # "waiting"

NotStuck ==
    ((\A c \in Children : tx[c] = "done") /\ Open = {}) => parent = "queued"
=============================================================================
