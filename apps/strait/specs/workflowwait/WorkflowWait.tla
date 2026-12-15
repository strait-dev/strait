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
  Events, MaxTime, MaxFaults,
  Cancels,       \* TRUE: a person may cancel the run
  \* The rules. Each Broken configuration turns one off.
  KeyLock,       \* an open holds the key's lock shared, the insert of an event holds it alone
  FreshRead,     \* the open reads the events in a statement that starts after it has the lock
  RunLock,       \* an open locks the run's row, as a match, a timer and a cancel do
  DurableMatch,  \* an event that is stored stays marked until its waits were looked at
  OldestEvent,   \* a match gives the oldest unused event, not the one that caused it
  TimerLooks,    \* a timeout looks for a stored event first
  Recheck,       \* a timer resolves only a wait that is still open
  DbClock,       \* due is compared with the database clock
  GroupCloses,   \* the first result of a select closes its other waits in the same transaction
  ReportBlocked, \* the end of a call asks for results the call has not heard, not for any result
  LookAtEnd,     \* the end of a call looks at the waits at all
  SweepKids,     \* a sweep repeats the cancel of the child runs of a canceled run
  ChildWithWait, \* the child run is created in the transaction that opens its wait
  FromCreate,    \* the events of a run count from runs.created_at; FALSE: from its first claim
  OnlyNew        \* a wait takes only events of the run's time; FALSE: any event of the key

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
  child,    \* wait -> "none", "running", "done", "canceled"
  faults,
  bad       \* names of promises a step broke

vars == <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>
NoTx == [w |-> None, at |-> "none", take |-> None]

Init ==
  /\ now = 0 /\ run = "queued" /\ created = FALSE /\ claimed = FALSE /\ born = -1 /\ started = -1 /\ live = FALSE /\ heard = {} /\ died = FALSE /\ tx = NoTx
  /\ wait = [w \in Waits |-> "none"] /\ due = [w \in Waits |-> Never] /\ got = [w \in Waits |-> None]
  /\ opened = <<>> /\ log = <<>> /\ ev = [e \in Events |-> "none"] /\ marked = {} /\ picked = {}
  /\ kids = [w \in Waits |-> 0] /\ child = [w \in Waits |-> "none"] /\ faults = 0 /\ bad = {}

Final == {"completed", "canceled"}
Settled == {w \in Waits : wait[w] \notin {"none", "open"}}
Used == {got[w] : w \in Waits} \ {None}
\* The events of a list that this run may take: stored after it started, and not used by it.
Usable(list) == {i \in 1..Len(list) : (~OnlyNew \/ i > started) /\ list[i] \notin Used}
\* The events the run is owed by the promise: stored after it was created, and not used.
Owed == {i \in 1..Len(log) : i > born /\ log[i] \notin Used}
Oldest(list) == list[CHOOSE i \in Usable(list) : \A j \in Usable(list) : i <= j]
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

Claim ==
  /\ created /\ run = "queued" /\ ~live
  /\ run' = "running" /\ live' = TRUE /\ heard' = Settled /\ died' = FALSE
  /\ started' = IF started = -1 THEN Len(log) ELSE started
  /\ bad' = IF claimed /\ ~died /\ Settled = heard THEN bad \cup {"IdleCall"} ELSE bad
  /\ claimed' = TRUE
  /\ UNCHANGED <<now, created, born, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults>>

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

\* It has the key (shared), then the run's row and the attempt. The claim check is here too.
OpenLock ==
  /\ tx.at = "asks" /\ run = "running"
  /\ KeyLock => \A e \in Events : ev[e] # "holds"
  /\ tx' = [tx EXCEPT !.at = "holds", !.take = IF FreshRead THEN Take(tx.w) ELSE @]
  /\ IF Kind[tx.w] = "child" /\ ~ChildWithWait
       THEN kids' = [kids EXCEPT ![tx.w] = @ + 1] /\ child' = [child EXCEPT ![tx.w] = "running"]
       ELSE UNCHANGED <<kids, child>>
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, wait, due, got, opened, log, ev, marked, picked, faults, bad>>

\* It inserts the wait, or a wait that has its result already, and commits.
OpenCommit ==
  /\ tx.at = "holds" /\ run = "running"
  /\ LET w == tx.w
         won == GroupCloses /\ w \in Group /\ \E x \in Group : wait[x] \in {"event", "timeout", "done"}
     IN /\ opened' = Append(opened, w)
        /\ due' = [due EXCEPT ![w] = IF Dur[w] = Never THEN Never ELSE now + Dur[w]]
        /\ IF won THEN wait' = [wait EXCEPT ![w] = "closed"] /\ UNCHANGED <<got, run>>
           ELSE IF tx.take # None THEN Resolve(w, "event", tx.take)
           ELSE IF Dur[w] = 0 THEN Resolve(w, "timeout", None)
           ELSE wait' = [wait EXCEPT ![w] = "open"] /\ UNCHANGED <<got, run>>
        /\ IF Kind[w] = "child" /\ ChildWithWait /\ ~won
             THEN kids' = [kids EXCEPT ![w] = @ + 1] /\ child' = [child EXCEPT ![w] = "running"]
             ELSE UNCHANGED <<kids, child>>
  /\ tx' = NoTx
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, log, ev, marked, picked, faults, bad>>

\* A live call hears of results with the reply to a save or a heartbeat.
Hear ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ heard # Settled
  /\ heard' = Settled
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>

Finished == \A w \in Waits : w \in heard \/ (w \in Group /\ GroupDone)

\* Every branch is blocked: the call ends and names the waits it is blocked on. The run's row is locked.
Suspend ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ ~Finished /\ \A w \in Waits : ~Ready(w)
  /\ live' = FALSE
  /\ run' = IF LookAtEnd /\ (IF ReportBlocked THEN Settled \ heard ELSE Settled) # {} THEN "queued" ELSE "waiting"
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>

Complete ==
  /\ live /\ tx.at = "none" /\ run = "running" /\ Finished
  /\ live' = FALSE /\ run' = "completed"
  /\ wait' = [w \in Waits |-> IF wait[w] = "open" THEN "closed" ELSE wait[w]]
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, tx, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>

\* The call dies at any point: its open transaction rolls back, its lease runs out, the run is queued.
Crash ==
  /\ live /\ faults < MaxFaults /\ run = "running"
  /\ faults' = faults + 1 /\ live' = FALSE /\ died' = TRUE /\ tx' = NoTx /\ run' = "queued"
  /\ UNCHANGED <<now, created, claimed, born, started, heard, wait, due, got, opened, log, ev, marked, picked, kids, child, bad>>

\* ---------------------------------------------------------------- events

\* The insert of an event holds the key alone.
EventLock(e) ==
  /\ ev[e] = "none" /\ \A f \in Events : f < e => ev[f] # "none"
  /\ KeyLock => tx.at # "holds" /\ \A f \in Events : ev[f] # "holds"
  /\ ev' = [ev EXCEPT ![e] = "holds"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, marked, picked, kids, child, faults, bad>>

EventCommit(e) ==
  /\ ev[e] = "holds"
  /\ ev' = [ev EXCEPT ![e] = "stored"] /\ log' = Append(log, e) /\ marked' = marked \cup {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, picked, kids, child, faults, bad>>

\* The process that matches a stored event dies. Its mark stays in the table, so a sweep does it again.
MatchLost(e) ==
  /\ e \in marked /\ ~DurableMatch /\ faults < MaxFaults
  /\ faults' = faults + 1 /\ marked' = marked \ {e}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, picked, kids, child, bad>>

\* A later transaction reads the open waits of the key, one block of runs at a time, locks their runs and
\* pairs waits and events from the oldest on. A wait that is not committed is not in what it reads, so
\* it does not stop for the run of that wait.
Match(e) ==
  /\ e \in marked /\ (OpenEventWaits = {} \/ RowFree)
  /\ marked' = marked \ {e}
  /\ LET can == run \notin Final /\ started # -1 /\ OpenEventWaits # {} /\ Usable(log) # {}
         own == \E i \in Usable(log) : log[i] = e
         give == IF OldestEvent THEN Oldest(log) ELSE e
     IN IF can /\ (OldestEvent \/ own)
          THEN /\ Resolve(FirstWait, "event", give)
               /\ bad' = IF give # Oldest(log) THEN bad \cup {"NotOldest"} ELSE bad
          ELSE UNCHANGED <<wait, got, run, bad>>
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, picked, kids, child, faults>>

\* ---------------------------------------------------------------- timers and children

\* Time matters only while a wait has a due time ahead.
Tick ==
  /\ now < MaxTime /\ \E w \in Waits : wait[w] = "open" /\ due[w] # Never /\ now < due[w]
  /\ now' = now + 1
  /\ UNCHANGED <<run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>

\* A leader reads the due waits. A leader that stalls after this acts on an old list, next to a new one.
Pick(w) ==
  /\ wait[w] = "open" /\ w \notin picked
  /\ due[w] <= (IF DbClock THEN now ELSE now + 1)
  /\ picked' = picked \cup {w}
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, kids, child, faults, bad>>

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

ChildEnds(w) ==
  /\ child[w] = "running" /\ child' = [child EXCEPT ![w] = "done"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>
\* The end of the child reaches its parent in a later transaction, which a sweep repeats after a kill.
Tell(w) ==
  /\ child[w] = "done" /\ wait[w] = "open" /\ RowFree
  /\ Resolve(w, "done", None)
  /\ UNCHANGED <<now, created, claimed, born, started, live, heard, died, tx, due, opened, log, ev, marked, picked, kids, child, faults, bad>>

Cancel ==
  /\ Cancels /\ created /\ run \notin Final /\ RowFree
  /\ run' = "canceled" /\ live' = FALSE /\ tx' = NoTx
  /\ wait' = [w \in Waits |-> IF wait[w] = "open" THEN "closed" ELSE wait[w]]
  /\ UNCHANGED <<now, created, claimed, born, started, heard, died, due, got, opened, log, ev, marked, picked, kids, child, faults, bad>>

\* The child runs are canceled after the commit, each in its own transaction, so that no transaction
\* locks a parent and its child.
CancelChild(w) ==
  /\ run = "canceled" /\ child[w] = "running" /\ child' = [child EXCEPT ![w] = "canceled"]
  /\ UNCHANGED <<now, run, created, claimed, born, started, live, heard, died, tx, wait, due, got, opened, log, ev, marked, picked, kids, faults, bad>>

CallStep == Create \/ Claim \/ OpenLock \/ OpenCommit \/ Hear \/ Suspend \/ Complete \/ \E w \in Waits : OpenAsk(w)
Other ==
  \/ \E e \in Events : EventCommit(e) \/ Match(e)
  \/ Tick \/ \E w \in Waits : Pick(w) \/ Fire(w) \/ ChildEnds(w) \/ Tell(w) \/ CancelChild(w)
Next == CallStep \/ Other \/ Crash \/ Cancel \/ \E e \in Events : EventLock(e) \/ MatchLost(e)

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(CallStep) /\ WF_vars(Tick)
  /\ \A e \in Events : WF_vars(EventCommit(e)) /\ WF_vars(Match(e))
  /\ \A w \in Waits : WF_vars(Pick(w)) /\ WF_vars(Fire(w))
       /\ WF_vars(run \notin Final /\ ChildEnds(w)) /\ WF_vars(Tell(w))
  /\ SweepKids => \A w \in Waits : WF_vars(CancelChild(w))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"queued", "running", "waiting"} \cup Final /\ live \in BOOLEAN
  /\ wait \in [Waits -> {"none", "open", "event", "timeout", "done", "closed"}]
  /\ ev \in [Events -> {"none", "holds", "stored"}] /\ marked \subseteq Events /\ heard \subseteq Waits
  /\ live => run = "running"

\* An event stored after the run was created is never missed: for each pair of an open wait and an
\* unused event there is a mark, so a match that makes the pair is still to come.
NoEventMissed ==
  (run \notin Final /\ created) =>
     Cardinality(OpenEventWaits) <= Cardinality(marked) \/ Cardinality(Owed) <= Cardinality(marked)
\* A run uses each event once.
EventOnce == \A v, w \in Waits : v # w /\ got[v] # None => got[v] # got[w]
\* A run never takes an event stored before it was created.
NoOldEvent == \A w \in Waits : got[w] # None => \E i \in 1..Len(log) : log[i] = got[w] /\ i > born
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
=============================================================================
