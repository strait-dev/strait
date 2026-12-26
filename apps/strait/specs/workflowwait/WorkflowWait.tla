---------------------------- MODULE WorkflowWait ----------------------------
\* The waits of one workflow run: sleeps, events, child runs, several at once, and a select over them.
\* Events arrive and timers fire on other processes while calls open waits, end and die. Design model
\* of P5, written before the code. Every event of the model has the key the event waits look for.
EXTENDS Integers, Sequences, FiniteSets, RunFSM

CONSTANTS
  Kind,          \* wait -> "event", "sleep" or "child"
  Dur,           \* wait -> its time to the due time, or Never
  After,         \* wait -> the waits whose results the code needs before it opens this one
  Group,         \* waits that are the branches of one select, or {}
  Raced,         \* waits inside a branch of step.race or step.all that another branch may decide against, or {}
  Events, MaxTime, MaxFaults,
  Cancels,       \* TRUE: a person may cancel the run
  \* The rules. Each Broken configuration turns one off.
  KeyLock,       \* an open holds the key's lock shared; the match takes it alone first, so it waits for openings under way
  FreshRead,     \* the open reads the events in a statement that starts after it has the lock
  RunLock,       \* an open locks the run's row, as a match, a timer and a cancel do
  DurableMatch,  \* an event that is stored stays marked until its waits were looked at
  OldestEvent,   \* a match gives the oldest unused event, not the one that caused it
  TimerLooks,    \* a timeout looks for a stored event first
  Recheck,       \* a timer resolves only a wait that is still open
  DbClock,       \* due is compared with the database clock
  GroupCloses,   \* the first result of a select closes its other waits in the same transaction
  BatchDecides,  \* a batch of events gives no event to a wait of a select that has its result in the batch
  ReportBlocked, \* the end of a call asks for results the call has not heard, not for any result
  LookAtEnd,     \* the end of a call looks at the waits at all
  SweepKids,     \* a sweep repeats the cancel of the child runs of a canceled run
  ChildWithWait, \* the child run is started after the opening committed, with the id the opening fixed
  FromCreate,    \* the events of a run count from runs.created_at; FALSE: from its first claim
  OnlyNew,       \* a wait takes only events of the run's time; FALSE: any event of the key
  SweepKeeps,    \* the sweep of events keeps one that an unfinished run created before it may take
  LostOpensClosed, \* a wait opened under a branch that lost is closed as it opens (workflow_branch_lost)
  LostCancelsChild, \* fix: the save that decides a group asks for the cancel of the child of an invoke of a lost branch
  EndCloses,     \* a run that ends by any move closes its open waits in the statement of the move
  AnyEnd,        \* TRUE: the run may also end by a move other than the end of its call or a cancel
  Quota,         \* TRUE: the project of the run may be at its run quota when a child is to start
  QuotaAdmits,   \* the start of a child takes the project's admission and counts its quota, as a trigger does
  QuotaWaits,    \* at the quota the start arms its timer again; the step fails only at its timeout
  ChildTimeout,  \* the time at which the invoke's own timeout passes
  Claims,        \* TRUE: a child starts queued, and is claimed and queued again while it is unfinished
  CancelLocks    \* the cancel of a child reads its state under the lock of its row, which the move keeps

Waits == 1..Len(Kind)
Never == 99
None == 0

VARIABLES
  now,      \* the database clock
  run, created, claimed,
  born,     \* how many events were stored when the run was created, or -1
  started,  \* how many events were stored when the run started by the rule of the code, or -1
  live,     \* a call is running
  heard,    \* the settled waits the last call knew of
  died,     \* the last call died, so the next one may have nothing new
  tx,       \* the transaction that opens a wait: [w, at, take], at is "none", "asks" or "holds"
  wait,     \* wait -> "none", "open", "event", "timeout", "done" or "closed"
  due, got, \* wait -> its due time, the event it took
  opened,   \* the waits in the order they opened
  log,      \* the stored events in order
  ev,       \* event -> "none", "holds" (inserted, not committed), "stored"
  marked,   \* stored events whose waits were not looked at yet
  picked,   \* waits a timer leader read as due
  kids,     \* wait -> child runs created for it
  toStart,  \* waits whose workflow_invoke timer is due: the child is started in a later transaction
  early,    \* events inserted before the run was created: received_at < runs.created_at
  swept,    \* events the sweep deleted
  lost,     \* waits whose branch a saved race or failed all decided against
  child,    \* wait -> "none", "queued", "running", "done", "canceled"
  asked,    \* a workflow_cancel_children timer of the run was written
  full,     \* the project holds as many runs as its quota allows
  aim,      \* wait -> the state a cancel read its child in without a lock, "none", or "spent" once its timer is gone
  faults,
  bad       \* names of promises a step broke

vars == <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad, toStart, early, swept, lost, asked, full, aim>>
newVars == <<toStart, early, swept, lost, asked, full, aim>>
NoTx == [w |-> None, at |-> "none", take |-> None]

Init ==
  /\ now = 0 /\ run = "queued" /\ created = FALSE /\ claimed = FALSE /\ born = -1 /\ started = -1 /\ live = FALSE /\ heard = {} /\ died = FALSE /\ tx = NoTx
  /\ wait = [w \in Waits |-> "none"] /\ due = [w \in Waits |-> Never] /\ got = [w \in Waits |-> None]
  /\ opened = <<>> /\ log = <<>> /\ ev = [e \in Events |-> "none"] /\ marked = {} /\ picked = {}
  /\ kids = [w \in Waits |-> 0] /\ child = [w \in Waits |-> "none"] /\ faults = 0 /\ bad = {}
  /\ toStart = {} /\ early = {} /\ swept = {} /\ lost = {} /\ asked = FALSE /\ full = FALSE
  /\ aim = [w \in Waits |-> "none"]

Final == {"completed", "canceled", "failed", "timed_out", "dead_letter"}
Settled == {w \in Waits : wait[w] \notin {"none", "open"}}
Used == {got[w] : w \in Waits} \ {None}
\* The events of a list that this run may take: received after it started (workflowEventCandidatesSQL:
\* received_at >= runs.created_at), not deleted, and not used by it.
Usable(list) == {i \in 1..Len(list) :
                   (~OnlyNew \/ IF FromCreate THEN list[i] \notin early ELSE i > started)
                   /\ list[i] \notin Used /\ list[i] \notin swept}
\* The events the run is owed by the promise: received after it was created, and not used. The time of an event
\* is received_at, the clock when its insert ran; two inserts may commit in the other order.
Owed == {i \in 1..Len(log) : log[i] \notin early /\ log[i] \notin Used}
\* The oldest by received_at, which is the order of the inserts: the events are numbered in that order.
Oldest(list) == list[CHOOSE i \in Usable(list) : \A j \in Usable(list) : list[i] <= list[j]]
\* The state a child starts in, and the children that have not ended.
Started == IF Claims THEN "queued" ELSE "running"
Unfinished(w) == child[w] \in {"queued", "running"}
\* Who holds the run's row keeps the others out.
Take(w) == IF Kind[w] = "event" /\ Usable(log) # {} THEN Oldest(log) ELSE None
RowFree == ~RunLock \/ tx.at # "holds"

OpenEventWaits == {i \in 1..Len(opened) : wait[opened[i]] = "open" /\ Kind[opened[i]] = "event"}
FirstWait == opened[CHOOSE i \in OpenEventWaits : \A j \in OpenEventWaits : i <= j]

\* One wait gets its result: the wait, the journal, the other waits of its select and the wake of the
\* run are one transaction that holds the run's row.
Resolve(w, how, e) ==
  /\ wait' = [x \in Waits |->
       IF x = w THEN how
       ELSE IF GroupCloses /\ {x, w} \subseteq Group /\ wait[x] = "open" THEN "closed" ELSE wait[x]]
  /\ got' = [got EXCEPT ![w] = e]
  /\ run' = IF run = "waiting" THEN "queued" ELSE run

\* ---------------------------------------------------------------- the call

\* The insert of the run. Events may be stored before it, and while the run is queued.
Create ==
  /\ ~created /\ created' = TRUE /\ born' = Len(log)
  /\ started' = IF FromCreate THEN Len(log) ELSE -1
  /\ UNCHANGED <<now, run, claimed, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

Claim ==
  /\ created /\ run = "queued" /\ ~live
  /\ run' = "running" /\ live' = TRUE /\ heard' = Settled /\ died' = FALSE
  /\ started' = IF started = -1 THEN Len(log) ELSE started
  /\ bad' = IF claimed /\ ~died /\ Settled = heard THEN bad \cup {"IdleCall"} ELSE bad
  /\ claimed' = TRUE
  /\ UNCHANGED <<now, created, born, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults>>
  /\ UNCHANGED newVars

\* The branch that won the select, as the code sees it.
GroupDone == Group \cap heard # {}
Ready(w) ==
  /\ wait[w] = "none" /\ ~(w \in Group /\ GroupDone)
  /\ After[w] \subseteq heard \/ (After[w] = Group /\ GroupDone)

\* The client opens a wait: its transaction starts and asks for the locks.
OpenAsk(w) ==
  /\ live /\ tx.at = "none" /\ Ready(w)
  /\ tx' = [w |-> w, at |-> "asks", take |-> Take(w)]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* It has the key (shared), then the run's row and the attempt. The claim check is here too.
OpenLock ==
  /\ tx.at = "asks" /\ run = "running"
  /\ tx' = [tx EXCEPT !.at = "holds", !.take = IF FreshRead THEN Take(tx.w) ELSE @]
  /\ IF Kind[tx.w] = "child" /\ ~ChildWithWait
       THEN kids' = [kids EXCEPT ![tx.w] = @ + 1] /\ child' = [child EXCEPT ![tx.w] = Started]
       ELSE UNCHANGED <<kids, child>>
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, wait, due, got, opened, log, ev, marked, picked, faults, bad>>
  /\ UNCHANGED newVars

\* It inserts the wait, or a wait that has its result already, and commits.
OpenCommit ==
  /\ tx.at = "holds" /\ run = "running"
  /\ LET w == tx.w
         won == \/ GroupCloses /\ w \in Group /\ \E x \in Group : wait[x] \in {"event", "timeout", "done"}
                \/ LostOpensClosed /\ w \in lost
     IN /\ opened' = Append(opened, w)
        /\ due' = [due EXCEPT ![w] = IF Dur[w] = Never THEN Never ELSE now + Dur[w]]
        /\ IF won THEN wait' = [wait EXCEPT ![w] = "closed"] /\ UNCHANGED <<got, run>>
           ELSE IF tx.take # None THEN Resolve(w, "event", tx.take)
           ELSE IF Dur[w] = 0 THEN Resolve(w, "timeout", None)
           ELSE wait' = [wait EXCEPT ![w] = "open"] /\ UNCHANGED <<got, run>>
        \* The opening fixes the id of the child and writes its workflow_invoke timer (openInvoke).
        /\ toStart' = IF Kind[w] = "child" /\ ChildWithWait /\ ~won THEN toStart \cup {w} ELSE toStart
        /\ bad' = IF w \in lost /\ tx.take # None /\ ~won THEN bad \cup {"LostTook"} ELSE bad
  /\ tx' = NoTx
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, log, ev, marked, picked, faults, kids, child, early, swept, lost, asked, full, aim>>

\* A live call hears of results with the reply to a save or a heartbeat.
Hear ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ heard # Settled
  /\ heard' = Settled
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

Finished == \A w \in Waits : w \in heard \/ (w \in Group /\ GroupDone)

\* Every branch is blocked: the call ends and names the waits it is blocked on. The run's row is locked.
Suspend ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ ~Finished /\ \A w \in Waits : ~Ready(w)
  /\ live' = FALSE
  /\ run' = IF LookAtEnd /\ (IF ReportBlocked THEN Settled \ heard ELSE Settled) # {} THEN "queued" ELSE "waiting"
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

Complete ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ Finished
  /\ live' = FALSE /\ run' = "completed"
  /\ wait' = [w \in Waits |-> IF wait[w] = "open" THEN "closed" ELSE wait[w]]
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, tx, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* The call dies at any point: its open transaction rolls back, its lease runs out, the run is queued.
Crash ==
  /\ live /\ faults < MaxFaults /\ run = "running"
  /\ faults' = faults + 1 /\ live' = FALSE /\ died' = TRUE /\ tx' = NoTx /\ run' = "queued"
  /\ UNCHANGED <<now, created, claimed, born, started, heard, wait, due, got, opened, log, ev, marked, picked, kids, child, bad>>
  /\ UNCHANGED newVars

\* ---------------------------------------------------------------- events

\* The insert of an event (SendKeyEvent, AddressEvent, SendPrefixEvents) takes no lock of its key: received_at is
\* the clock of its insert, and its workflow_event timer is written in the same statement. The order of the events
\* is the order of the inserts, which may commit in the other order.
EventLock(e) ==
  /\ ev[e] = "none" /\ \A f \in Events : f < e => ev[f] # "none"
  /\ ev' = [ev EXCEPT ![e] = "holds"]
  /\ early' = IF created THEN early ELSE early \cup {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, marked, picked, kids, child, faults, bad, toStart, swept, lost, asked, full, aim>>

EventCommit(e) ==
  /\ ev[e] = "holds"
  /\ ev' = [ev EXCEPT ![e] = "stored"] /\ log' = Append(log, e) /\ marked' = marked \cup {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* The process that matches a stored event dies. Its mark stays in the table, so a sweep does it again.
MatchLost(e) ==
  /\ e \in marked /\ ~DurableMatch /\ faults < MaxFaults
  /\ faults' = faults + 1 /\ marked' = marked \ {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, picked, kids, child, bad>>
  /\ UNCHANGED newVars

\* A later transaction (fireWaitTimers) first waits until no opening on the key is under way
\* (PassWorkflowEventKeys takes the key alone and gives it back), reads the open waits of the key, one block of runs
\* at a time, locks their runs and pairs waits and events from the oldest on. A wait that is not committed is not in what it reads, so
\* it does not stop for the run of that wait.
Match(e) ==
  /\ e \in marked /\ (KeyLock => tx.at # "holds") /\ (OpenEventWaits = {} \/ RowFree)
  /\ marked' = marked \ {e}
  /\ LET can == run \notin Final /\ started # -1 /\ OpenEventWaits # {} /\ Usable(log) # {}
         own == \E i \in Usable(log) : log[i] = e
         give == IF OldestEvent THEN Oldest(log) ELSE e
     IN IF can /\ (OldestEvent \/ own)
          THEN /\ Resolve(FirstWait, "event", give)
               /\ bad' = IF give # Oldest(log) THEN bad \cup {"NotOldest"} ELSE bad
          ELSE UNCHANGED <<wait, got, run, bad>>
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, picked, kids, child, faults>>
  /\ UNCHANGED newVars

\* One batch of timers takes every marked event: the open waits are paired with the unused events from the oldest of
\* each, and the results are written together. Only the first result of a select is written. Without the rule
\* (BatchDecides) a later wait of that select takes an event too, whose result is dropped with the event.
MatchAll ==
  /\ Cardinality(marked) > 1 /\ OldestEvent /\ (KeyLock => tx.at # "holds") /\ RowFree
  /\ run \notin Final /\ started # -1 /\ OpenEventWaits # {} /\ Usable(log) # {}
  /\ marked' = {}
  /\ LET events == {log[i] : i \in Usable(log)}
         decided(i) == opened[i] \in Group /\ \E j \in OpenEventWaits : j < i /\ opened[j] \in Group
         asking == {i \in OpenEventWaits : ~BatchDecides \/ ~decided(i)}
         place(i) == Cardinality({j \in asking : j <= i})
         takes == {i \in asking : place(i) <= Cardinality(events)}
         event(i) == CHOOSE e \in events : Cardinality({f \in events : f <= e}) = place(i)
         kept == {i \in takes : ~decided(i)}
         at(w) == CHOOSE i \in kept : opened[i] = w
         won == {opened[i] : i \in kept}
     IN /\ wait' = [w \in Waits |-> IF w \in won THEN "event"
                                    ELSE IF GroupCloses /\ w \in Group /\ Group \cap won # {} /\ wait[w] = "open" THEN "closed"
                                    ELSE wait[w]]
        /\ got' = [w \in Waits |-> IF w \in won THEN event(at(w)) ELSE got[w]]
  /\ run' = IF run = "waiting" THEN "queued" ELSE run
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* ---------------------------------------------------------------- timers and children

\* Time matters only while a wait has a due time ahead.
Tick ==
  /\ now < MaxTime
  /\ \/ \E w \in Waits : wait[w] = "open" /\ due[w] # Never /\ now < due[w]
     \/ Quota /\ full /\ toStart # {} /\ now < ChildTimeout
  /\ now' = now + 1
  /\ UNCHANGED <<run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* A leader reads the due waits. A leader that stalls after this acts on an old list, next to a new one.
Pick(w) ==
  /\ wait[w] = "open" /\ w \notin picked
  /\ due[w] <= (IF DbClock THEN now ELSE now + 1)
  /\ picked' = picked \cup {w}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

Fire(w) ==
  /\ w \in picked /\ RowFree /\ run \notin Final
  /\ picked' = picked \ {w}
  /\ LET open == wait[w] = "open" \/ ~Recheck
         event == Kind[w] = "event" /\ Usable(log) # {}
     IN IF ~open THEN UNCHANGED <<wait, got, run, bad>>
        ELSE /\ IF event /\ TimerLooks THEN Resolve(w, "event", Oldest(log)) ELSE Resolve(w, "timeout", None)
             /\ bad' = bad \cup (IF event /\ ~TimerLooks THEN {"TimeoutOverEvent"} ELSE {})
                           \cup (IF now < due[w] THEN {"Early"} ELSE {})
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, marked, kids, child, faults>>
  /\ UNCHANGED newVars

\* The workflow_invoke timer: the batch takes the project's admission lock (store.LockProjectsAdmission), then
\* StartWorkflowChild locks the run, and starts the child with the fixed id if the wait is open, the run has not ended,
\* no child was started and the project has room under its run quota (runs.Admission.AdmitChild). A second fire
\* finds the child and starts nothing. At the quota no child starts: the timer is armed again, 1 s doubling to 60 s
\* (workflowChildRetryAt), and the step fails with strait.quota_exceeded only once the invoke's own timeout passed;
\* the run's deadline ends the run itself.
StartKid(w) ==
  /\ w \in toStart /\ RowFree
  /\ LET go == wait[w] = "open" /\ run \notin Final /\ kids[w] = 0
         limited == go /\ full /\ QuotaAdmits
     IN IF limited /\ QuotaWaits /\ now < ChildTimeout
          THEN UNCHANGED <<toStart, kids, child, wait, got, run, bad>>
        ELSE IF limited
          THEN /\ toStart' = toStart \ {w}
               /\ Resolve(w, "done", None)
               /\ bad' = bad \cup (IF now < ChildTimeout THEN {"EarlyQuota"} ELSE {})
               /\ UNCHANGED <<kids, child>>
        ELSE /\ toStart' = toStart \ {w}
             /\ IF go
                  THEN /\ kids' = [kids EXCEPT ![w] = @ + 1] /\ child' = [child EXCEPT ![w] = Started]
                       /\ bad' = bad \cup (IF full THEN {"PastQuota"} ELSE {})
                  ELSE UNCHANGED <<kids, child, bad>>
             /\ UNCHANGED <<wait, got, run>>
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, marked, picked, faults, early, swept, lost, asked, full, aim>>

\* Runs of the project start and end on their own: the project reaches its run quota and has room again.
QuotaTurn ==
  /\ Quota /\ full' = ~full
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad, toStart, early, swept, lost, asked, aim>>

\* The call saves a race (or a failed all) that another branch decided: workflowBranchCloseCTE fails the waiting
\* rows of the branches that lost, in the statement of the save, which locks the attempt. Their wait rows are
\* closed by every transaction that resolves waits before it gives a result (CloseLostWorkflowWaits), so no
\* result reaches them: the model closes them here. A child already started goes on until its own end, unless the
\* fix closes the wait and writes the workflow_cancel_children timer in the same statement (CancelFire).
Lose(w) ==
  /\ w \in Raced /\ w \notin lost /\ wait[w] \in {"none", "open"}
  /\ live /\ tx.at = "none" /\ run = "running"
  /\ lost' = lost \cup {w}
  /\ wait' = [wait EXCEPT ![w] = IF @ = "open" THEN "closed" ELSE @]
  /\ asked' = IF LostCancelsChild /\ Kind[w] = "child" THEN TRUE ELSE asked
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, due, got, opened, log, ev, marked, picked, kids, child, faults, bad, toStart, early, swept, full, aim>>

\* SweepRetainedEvents deletes an event past its retention. It keeps an event with a key while a run created before
\* it has not ended.
Sweep(e) ==
  /\ ev[e] = "stored" /\ e \notin Used /\ e \notin swept /\ (SweepKeeps => run \in Final \/ e \in early)
  /\ swept' = swept \cup {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad, toStart, early, lost, asked, full, aim>>

ChildEnds(w) ==
  /\ child[w] = "running" /\ child' = [child EXCEPT ![w] = "done"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>
  /\ UNCHANGED newVars
\* A worker claims the child, and a child that waited or is tried again is queued again.
ChildTurns(w) ==
  /\ Claims /\ Unfinished(w)
  /\ child' = [child EXCEPT ![w] = IF @ = "queued" THEN "running" ELSE "queued"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>
  /\ UNCHANGED newVars
\* The end of the child reaches its parent in a later transaction, which a sweep repeats after a kill.
Tell(w) ==
  /\ child[w] = "done" /\ wait[w] = "open" /\ RowFree
  /\ Resolve(w, "done", None)
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

Cancel ==
  /\ Cancels /\ created /\ run \notin Final /\ RowFree
  /\ run' = "canceled" /\ live' = FALSE /\ tx' = NoTx
  /\ wait' = [w \in Waits |-> IF wait[w] = "open" THEN "closed" ELSE wait[w]]
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED newVars

\* The child runs are canceled after the commit, each in its own transaction, so that no transaction
\* locks a parent and its child.
CancelChild(w) ==
  /\ CancelLocks /\ run = "canceled" /\ Unfinished(w) /\ child' = [child EXCEPT ![w] = "canceled"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>
  /\ UNCHANGED newVars

\* A run ends by a move other than the end of its call or a cancel (store.MoveRuns: the end of a call that fails,
\* the lease sweep to the dead letter queue, a timeout). The statement of the move closes the open waits of the run
\* and writes its workflow_cancel_children timer.
EndMove(to) ==
  /\ AnyEnd /\ created /\ run \notin Final /\ RowFree
  /\ to \in {"completed", "failed", "timed_out", "dead_letter"} /\ RunStep(run, to)
  /\ run' = to /\ live' = FALSE /\ tx' = NoTx /\ asked' = TRUE
  /\ wait' = IF EndCloses THEN [w \in Waits |-> IF wait[w] = "open" THEN "closed" ELSE wait[w]] ELSE wait
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, due, got, opened, log, ev, marked, picked, kids, child, faults, bad, toStart, early, swept, lost, full, aim>>

\* The workflow_cancel_children timer (ListWorkflowChildrenToCancel): it reads the children of the closed waits of
\* the run and cancels each in a transaction of its own. A child of a wait that is still open is not read: in a run
\* that has ended, that child is missed.
CancelFire(w) ==
  /\ CancelLocks /\ asked /\ Unfinished(w) /\ (wait[w] # "open" \/ run \in Final)
  /\ IF wait[w] = "open"
       THEN bad' = bad \cup {"MissedChild"} /\ UNCHANGED child
       ELSE child' = [child EXCEPT ![w] = "canceled"] /\ UNCHANGED bad
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults>>
  /\ UNCHANGED newVars

\* The same cancel without the lock: it reads the state of the child, and then moves the child from that state. The
\* move is refused when the child moved between the two, and the timer is spent all the same.
CancelRead(w) ==
  /\ ~CancelLocks /\ (asked \/ run = "canceled") /\ Unfinished(w) /\ wait[w] # "open" /\ aim[w] = "none"
  /\ aim' = [aim EXCEPT ![w] = child[w]]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
  /\ UNCHANGED <<toStart, early, swept, lost, asked, full>>
CancelMove(w) ==
  /\ aim[w] \in {"queued", "running"}
  /\ child' = [child EXCEPT ![w] = IF @ = aim[w] THEN "canceled" ELSE @]
  /\ aim' = [aim EXCEPT ![w] = "spent"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>
  /\ UNCHANGED <<toStart, early, swept, lost, asked, full>>

CallStep == Create \/ Claim \/ OpenLock \/ OpenCommit \/ Hear \/ Suspend \/ Complete \/ \E w \in Waits : OpenAsk(w)
Other ==
  \/ \E e \in Events : EventCommit(e) \/ Match(e)
  \/ MatchAll \/ Tick \/ QuotaTurn \/ \E w \in Waits : Pick(w) \/ Fire(w) \/ StartKid(w) \/ ChildEnds(w) \/ Tell(w) \/ CancelChild(w) \/ CancelFire(w)
                              \/ ChildTurns(w) \/ CancelRead(w) \/ CancelMove(w)
Next == CallStep \/ Other \/ Crash \/ Cancel \/ (\E to \in RunStates : EndMove(to)) \/ (\E w \in Waits : Lose(w)) \/ \E e \in Events : EventLock(e) \/ MatchLost(e) \/ Sweep(e)

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(CallStep) /\ WF_vars(Tick)
  /\ \A e \in Events : WF_vars(EventCommit(e)) /\ WF_vars(Match(e))
  /\ \A w \in Waits : WF_vars(Pick(w)) /\ WF_vars(Fire(w)) /\ WF_vars(StartKid(w))
       /\ WF_vars(run \notin Final /\ ChildEnds(w)) /\ WF_vars(Tell(w))
  /\ SweepKids => \A w \in Waits : WF_vars(CancelChild(w)) /\ WF_vars(CancelFire(w)) /\ WF_vars(CancelRead(w)) /\ WF_vars(CancelMove(w))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"queued", "running", "waiting"} \cup Final /\ live \in BOOLEAN
  /\ wait \in [Waits -> {"none", "open", "event", "timeout", "done", "closed"}]
  /\ ev \in [Events -> {"none", "holds", "stored"}] /\ marked \subseteq Events /\ heard \subseteq Waits
  /\ live => run = "running"
  /\ toStart \subseteq Waits /\ early \subseteq Events /\ swept \subseteq Events /\ lost \subseteq Waits /\ asked \in BOOLEAN
  /\ full \in BOOLEAN /\ aim \in [Waits -> {"none", "queued", "running", "spent"}]
  /\ child \in [Waits -> {"none", "queued", "running", "done", "canceled"}]

\* An event stored after the run was created is never missed: for each pair of an open wait and an
\* unused event there is a mark, so a match that makes the pair is still to come.
NoEventMissed ==
  (run \notin Final /\ created) =>
     Cardinality(OpenEventWaits) <= Cardinality(marked) \/ Cardinality(Owed) <= Cardinality(marked)
\* A run uses each event once.
EventOnce == \A v, w \in Waits : v # w /\ got[v] # None => got[v] # got[w]
\* A run never takes an event stored before it was created.
NoOldEvent == \A w \in Waits : got[w] # None => got[w] \notin early
\* A wait takes the oldest event it can.
OldestFirst == "NotOldest" \notin bad
\* A wait does not time out over an event that was stored in time.
EventBeatsTimeout == "TimeoutOverEvent" \notin bad
\* No sleep and no timeout ends early by the database clock.
NeverEarly == "Early" \notin bad
\* A run sleeps only when every result was heard and a wait is open.
SleepsOnlyBlocked == run = "waiting" => Settled = heard /\ \E w \in Waits : wait[w] = "open"
\* A call starts only for something new, or after one that died.
NoIdleCall == "IdleCall" \notin bad
\* A select has one result, and its other waits take nothing.
OneResult == Cardinality({w \in Group : wait[w] \in {"event", "timeout", "done"}}) <= 1
\* A wait of a branch that lost takes no event: it would be gone for a later wait of the run.
LostTakesNothing == "LostTook" \notin bad
\* The child of an invoke in a branch that lost does not go on running: its cancel is asked for.
LostChildStopped == \A w \in lost : Unfinished(w) => asked
\* A run that has ended has no open wait.
EndClosesWaits == run \in Final => \A w \in Waits : wait[w] # "open"
\* The cancel of the children of an ended run finds the child of each of its waits.
CancelFindsChild == "MissedChild" \notin bad
\* The child of an invoke never starts while the project is at its run quota.
NeverPastQuota == "PastQuota" \notin bad
\* At the quota the step of an invoke fails only once its own timeout passed.
QuotaFailsAtTimeout == "EarlyQuota" \notin bad
\* One child for each step, also after a kill.
OneChild == \A w \in Waits : kids[w] <= 1
\* A result never changes.
ResultStays == [][\A w \in Settled : wait'[w] = wait[w] /\ got'[w] = got[w]]_vars
RunMovesLegal == [][RunStep(run, run')]_vars

Ends == <>(run \in Final)
\* The cancel of a run reaches its child runs.
CancelReachesChild == \A w \in Waits : (run = "canceled" /\ kids[w] > 0) ~> child[w] \in {"done", "canceled"}

\* Shapes of workflows for the configurations.
KindEvents == <<"event", "event", "sleep">>     DurEvents == <<Never, 2, 1>>
AfterSeq == <<{}, {1}, {}>>
KindMixed == <<"event", "sleep", "child">>      DurMixed == <<2, 1, Never>>
AfterNone == <<{}, {}, {}>>
KindSelect == <<"event", "sleep", "event">>     DurSelect == <<Never, 1, 2>>
AfterSelect == <<{}, {}, {1, 2}>>
KindPair == <<"event", "event">>                DurPair == <<2, 2>>
AfterPair == <<{}, {}>>
DurLive == <<3, 2, 1>>
KindSelects == <<"event", "event", "event">>   DurSelects == <<Never, Never, Never>>
KindRace == <<"event", "child">>                DurRace == <<Never, Never>>
AfterRace == <<{}, {}>>
KindChild == <<"child">>                         DurChild == <<Never>>
AfterOne == <<{}>>
=============================================================================
