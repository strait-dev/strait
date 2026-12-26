------------------------------ MODULE DepWait -------------------------------
(***************************************************************************)
(* Runs held on job dependencies. A trigger reads the gate, and a run whose *)
(* dependencies are not met is stored waiting, never started. Nothing else *)
(* moves it: when a dependency's run ends, the process that ended it lists *)
(* the waiting runs of the jobs that depend on it and queues the ones whose *)
(* dependencies are now met. A sweep under the scheduler's leader lock     *)
(* repairs what that pass loses. README.md maps every action to the code.   *)
(*                                                                         *)
(* Run r depends on one run of another job, found by its dependency key.   *)
(* Runs are listed oldest first, a bounded window at a time.               *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences, RunFSM

CONSTANTS
    Runs,           \* dependent runs, in creation order r1 < r2
    ListLimit,      \* ListWaitingRunsByJobIDs limit (1000 in the code)
    Crashes,        \* process crashes between a commit and its post-commit work
    TriggerRace,    \* TRUE: the gate read and the insert are separate steps
    Sweep,          \* TRUE: the sweep releases held runs whose dependencies are met
    Guards,         \* "check": a release re-checks the dependencies
    Fenced,         \* TRUE: a release moves a run only while it has never started (WithRunNeverStarted)
    Starts          \* TRUE: a queued run can start and open a wait before a release writes

VARIABLES
    met,        \* met[r]: the run r depends on has ended with the condition
    seen,       \* what r's trigger read at the gate: "unread", "met" or "unmet"
    st,         \* st[r]: runs.state of r: "none", "waiting", "queued" or "running"
    started,    \* started[r]: runs.started_at is set
    owed,       \* ended dependencies whose post-commit release has not run
    listed,     \* listed[d]: the runs the pass for dependency d listed and has not checked
    pass,       \* pass[d]: the runs that pass found met and has not written
    page,       \* the held runs the sweep listed and has not checked
    swept,      \* the sweep between a run it found met and its write
    crashes,
    early,      \* history: a run was queued with its dependencies unmet
    resumed     \* history: a release queued a run that had started and was waiting for something else

vars == <<met, seen, st, started, owed, listed, pass, page, swept, crashes, early, resumed>>

RunOrder == CHOOSE f \in [Runs -> 1..Cardinality(Runs)] : \A a, b \in Runs : a # b => f[a] # f[b]

NoRuns == [d \in Runs |-> {}]

Init ==
    /\ met = [r \in Runs |-> FALSE]
    /\ seen = [r \in Runs |-> "unread"]
    /\ st = [r \in Runs |-> "none"]
    /\ started = [r \in Runs |-> FALSE]
    /\ owed = {} /\ listed = NoRuns /\ pass = NoRuns /\ page = {} /\ swept = {} /\ crashes = 0 /\ early = FALSE /\ resumed = FALSE

\* holdForDependencies: AreJobDependenciesSatisfied inside the guard
\* transaction. Without TriggerRace it is the same transaction as the insert and
\* the dependency's commit is ordered wholly before or after both.
TriggerRead(r) ==
    /\ seen[r] = "unread" /\ TriggerRace
    /\ seen' = [seen EXCEPT ![r] = IF met[r] THEN "met" ELSE "unmet"]
    /\ UNCHANGED <<met, st, started, owed, listed, pass, page, swept, crashes, early, resumed>>

\* Trigger: runs.Triggerer.Trigger -> createWaiting, or EnqueueInTx when met.
TriggerWrite(r) ==
    /\ st[r] = "none"
    /\ IF TriggerRace
          THEN /\ seen[r] # "unread"
               /\ st' = [st EXCEPT ![r] = IF seen[r] = "met" THEN "queued" ELSE "waiting"]
          ELSE st' = [st EXCEPT ![r] = IF met[r] THEN "queued" ELSE "waiting"]
    /\ UNCHANGED <<met, seen, started, owed, listed, pass, page, swept, crashes, early, resumed>>

\* A dependency run reaches a final state: the executor, the reaper or the API
\* commits it, and then calls pipeline.OnJobRunTerminal.
DepEnds(r) ==
    /\ ~met[r]
    /\ met' = [met EXCEPT ![r] = TRUE]
    /\ owed' = owed \cup {r}
    /\ UNCHANGED <<seen, st, started, listed, pass, page, swept, crashes, early, resumed>>

\* The process dies after the commit and before OnJobRunTerminal runs, or in the
\* middle of a pass or of a sweep.
Crash ==
    /\ crashes < Crashes /\ (owed # {} \/ listed # NoRuns \/ pass # NoRuns \/ page # {} \/ swept # {})
    /\ crashes' = crashes + 1
    /\ owed' = {} /\ listed' = NoRuns /\ pass' = NoRuns /\ page' = {} /\ swept' = {}
    /\ UNCHANGED <<met, seen, st, started, early, resumed>>

\* tryReleaseDependencyRuns, for the end of dependency d: ListWaitingRunsByJobIDs, the runs that wait
\* and never started, oldest first, at most ListLimit, whatever dependency key each waits on. The
\* passes of two ended dependencies run side by side.
Held == {r \in Runs : st[r] = "waiting" /\ ~started[r]}
Window ==
    {r \in Held : Cardinality({q \in Held : RunOrder[q] < RunOrder[r]}) < ListLimit}

ReleaseList(d) ==
    /\ d \in owed
    /\ owed' = owed \ {d}
    /\ listed' = [listed EXCEPT ![d] = Window]
    /\ UNCHANGED <<met, seen, st, started, pass, page, swept, crashes, early, resumed>>

\* ListRunsWithSatisfiedDependencies: one statement decides every listed run.
ReleaseCheck(d) ==
    /\ listed[d] # {}
    /\ listed' = [listed EXCEPT ![d] = {}]
    /\ pass' = [pass EXCEPT ![d] = {r \in listed[d] : "check" \notin Guards \/ met[r]}]
    /\ UNCHANGED <<met, seen, st, started, owed, page, swept, crashes, early, resumed>>

\* UpdateRunStatus(waiting, queued) with WithRunNeverStarted: the move also requires started_at IS
\* NULL, so a run that started and opened a wait since the list is not queued.
Releasable(r) == st[r] = "waiting" /\ (Fenced => ~started[r])

ReleaseWrite(d, r) ==
    /\ r \in pass[d]
    /\ pass' = [pass EXCEPT ![d] = @ \ {r}]
    /\ IF Releasable(r)
          THEN /\ st' = [st EXCEPT ![r] = "queued"]
               /\ early' = (early \/ ~met[r])
               /\ resumed' = (resumed \/ started[r])
          ELSE UNCHANGED <<st, early, resumed>>
    /\ UNCHANGED <<met, seen, started, owed, listed, page, swept, crashes>>

\* The sweep (DependencyRelease), one at a time under the leader lock: ListHeldRuns pages every held
\* run by (created_at, id), so no window hides a run.
SweepList ==
    /\ Sweep /\ page = {} /\ swept = {} /\ Held # {}
    /\ page' = Held
    /\ UNCHANGED <<met, seen, st, started, owed, listed, pass, swept, crashes, early, resumed>>

\* AreJobDependenciesSatisfied about one listed run, which may have moved since the list. Its write
\* comes before the next check, and a stop between the two loses the read.
SweepCheck(r) ==
    /\ r \in page /\ swept = {}
    /\ page' = page \ {r}
    /\ swept' = IF "check" \notin Guards \/ met[r] THEN {r} ELSE {}
    /\ UNCHANGED <<met, seen, st, started, owed, listed, pass, crashes, early, resumed>>

\* UpdateRunStatus(waiting, queued) under WithRunNeverStarted is fenced on the state and on
\* started_at, so a run that left waiting or started since the read is left alone.
SweepWrite(r) ==
    /\ r \in swept
    /\ swept' = swept \ {r}
    /\ IF Releasable(r)
          THEN /\ st' = [st EXCEPT ![r] = "queued"]
               /\ early' = (early \/ ~met[r])
               /\ resumed' = (resumed \/ started[r])
          ELSE UNCHANGED <<st, early, resumed>>
    /\ UNCHANGED <<met, seen, started, owed, listed, pass, page, crashes>>

\* A claim starts the queued run, and the job opens an event wait: the run is waiting again, with
\* started_at set, and its wake is the event's, not a dependency's.
Start(r) ==
    /\ Starts /\ st[r] = "queued"
    /\ st' = [st EXCEPT ![r] = "running"] /\ started' = [started EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<met, seen, owed, listed, pass, page, swept, crashes, early, resumed>>

OpensWait(r) ==
    /\ st[r] = "running"
    /\ st' = [st EXCEPT ![r] = "waiting"]
    /\ UNCHANGED <<met, seen, started, owed, listed, pass, page, swept, crashes, early, resumed>>

Next ==
    \/ \E r \in Runs : TriggerRead(r) \/ TriggerWrite(r) \/ DepEnds(r)
                       \/ ReleaseList(r) \/ ReleaseCheck(r) \/ SweepCheck(r) \/ SweepWrite(r)
                       \/ Start(r) \/ OpensWait(r)
    \/ \E d, r \in Runs : ReleaseWrite(d, r)
    \/ SweepList \/ Crash

Fairness ==
    /\ \A r \in Runs : WF_vars(TriggerWrite(r)) /\ WF_vars(ReleaseList(r)) /\ WF_vars(ReleaseCheck(r))
                       /\ WF_vars(SweepCheck(r)) /\ WF_vars(SweepWrite(r))
    /\ WF_vars(SweepList)
    /\ \A d, r \in Runs : WF_vars(ReleaseWrite(d, r))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ met \in [Runs -> BOOLEAN]
    /\ seen \in [Runs -> {"unread", "met", "unmet"}]
    /\ st \in [Runs -> {"none", "waiting", "queued", "running"}]
    /\ started \in [Runs -> BOOLEAN]
    /\ owed \subseteq Runs /\ page \subseteq Runs /\ swept \subseteq Runs
    /\ listed \in [Runs -> SUBSET Runs] /\ pass \in [Runs -> SUBSET Runs]
    /\ crashes \in 0..Crashes

\* The run row only takes edges of the run move table: a held run is created in
\* waiting and moves to queued.
RunMovesLegal ==
    [][\A r \in Runs : st'[r] = st[r] \/ st[r] = "none" \/ RunStep(st[r], st'[r])]_vars

\* A held run is queued only when what it waits for has happened.
NeverQueuedEarly == ~early

\* A release never queues a run that started and is waiting for something else.
NeverResumedFromAWait == ~resumed

\* A held run, one that never started, whose dependencies are met is queued, whatever order things
\* happen in and wherever a process stopped.
HeldRunsRelease == \A r \in Runs : (st[r] = "waiting" /\ ~started[r] /\ met[r]) ~> (st[r] = "queued")

=============================================================================
