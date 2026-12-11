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
    pass,       \* the release pass between its list and its writes
    swept,      \* the sweep between a run it found met and its write
    crashes,
    early,      \* history: a run was queued with its dependencies unmet
    resumed     \* history: a release queued a run that had started and was waiting for something else

vars == <<met, seen, st, started, owed, pass, swept, crashes, early, resumed>>

RunOrder == CHOOSE f \in [Runs -> 1..Cardinality(Runs)] : \A a, b \in Runs : a # b => f[a] # f[b]

Init ==
    /\ met = [r \in Runs |-> FALSE]
    /\ seen = [r \in Runs |-> "unread"]
    /\ st = [r \in Runs |-> "none"]
    /\ started = [r \in Runs |-> FALSE]
    /\ owed = {} /\ pass = {} /\ swept = {} /\ crashes = 0 /\ early = FALSE /\ resumed = FALSE

\* triggerDependenciesSatisfied: AreJobDependenciesSatisfied inside the guard
\* transaction. Without TriggerRace it is the same transaction as the insert and
\* the dependency's commit is ordered wholly before or after both.
TriggerRead(r) ==
    /\ seen[r] = "unread" /\ TriggerRace
    /\ seen' = [seen EXCEPT ![r] = IF met[r] THEN "met" ELSE "unmet"]
    /\ UNCHANGED <<met, st, started, owed, pass, swept, crashes, early, resumed>>

\* Trigger: runs.Triggerer.Trigger -> createWaiting, or EnqueueInTx when met.
TriggerWrite(r) ==
    /\ st[r] = "none"
    /\ IF TriggerRace
          THEN /\ seen[r] # "unread"
               /\ st' = [st EXCEPT ![r] = IF seen[r] = "met" THEN "queued" ELSE "waiting"]
          ELSE st' = [st EXCEPT ![r] = IF met[r] THEN "queued" ELSE "waiting"]
    /\ UNCHANGED <<met, seen, started, owed, pass, swept, crashes, early, resumed>>

\* A dependency run reaches a final state: the executor, the reaper or the API
\* commits it, and then calls workflow.OnJobRunTerminal.
DepEnds(r) ==
    /\ ~met[r]
    /\ met' = [met EXCEPT ![r] = TRUE]
    /\ owed' = owed \cup {r}
    /\ UNCHANGED <<seen, st, started, pass, swept, crashes, early, resumed>>

\* The process dies after the commit and before OnJobRunTerminal runs, or in the
\* middle of a pass or of a sweep.
Crash ==
    /\ crashes < Crashes /\ (owed # {} \/ pass # {} \/ swept # {})
    /\ crashes' = crashes + 1
    /\ owed' = {} /\ pass' = {} /\ swept' = {}
    /\ UNCHANGED <<met, seen, st, started, early, resumed>>

\* tryReleaseDependencyRuns: ListWaitingRunsByJobIDs, oldest first, at most
\* ListLimit, whatever dependency key each waits on.
Waiting == {r \in Runs : st[r] = "waiting"}
Window ==
    {r \in Waiting : Cardinality({q \in Waiting : RunOrder[q] < RunOrder[r]}) < ListLimit}

ReleaseList ==
    /\ owed # {} /\ pass = {}
    /\ \E d \in owed :
         /\ owed' = owed \ {d}
         /\ pass' = Window
    /\ UNCHANGED <<met, seen, st, started, swept, crashes, early, resumed>>

\* ListRunsWithSatisfiedDependencies, then UpdateRunStatus(waiting, queued) with
\* WithRunNeverStarted: the move also requires started_at IS NULL, so a run that started and
\* opened a wait since the list is not queued.
Releasable(r) == st[r] = "waiting" /\ (Fenced => ~started[r])

ReleaseWrite(r) ==
    /\ r \in pass
    /\ pass' = pass \ {r}
    /\ IF Releasable(r) /\ ("check" \in Guards => met[r])
          THEN /\ st' = [st EXCEPT ![r] = "queued"]
               /\ early' = (early \/ ~met[r])
               /\ resumed' = (resumed \/ started[r])
          ELSE UNCHANGED <<st, early, resumed>>
    /\ UNCHANGED <<met, seen, started, owed, swept, crashes>>

\* The sweep (DependencyRelease): it pages every held run by (created_at, id), so no
\* window hides a run, and asks AreJobDependenciesSatisfied about each. Its read
\* and its write are two steps, and a stop between them loses the read.
SweepCheck(r) ==
    /\ Sweep /\ st[r] = "waiting" /\ ~started[r] /\ r \notin swept
    /\ ("check" \notin Guards \/ met[r])
    /\ swept' = swept \cup {r}
    /\ UNCHANGED <<met, seen, st, started, owed, pass, crashes, early, resumed>>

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
    /\ UNCHANGED <<met, seen, started, owed, pass, crashes>>

\* A claim starts the queued run, and the job opens an event wait: the run is waiting again, with
\* started_at set, and its wake is the event's, not a dependency's.
Start(r) ==
    /\ Starts /\ st[r] = "queued"
    /\ st' = [st EXCEPT ![r] = "running"] /\ started' = [started EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<met, seen, owed, pass, swept, crashes, early, resumed>>

OpensWait(r) ==
    /\ st[r] = "running"
    /\ st' = [st EXCEPT ![r] = "waiting"]
    /\ UNCHANGED <<met, seen, started, owed, pass, swept, crashes, early, resumed>>

Next ==
    \/ \E r \in Runs : TriggerRead(r) \/ TriggerWrite(r) \/ DepEnds(r)
                       \/ ReleaseWrite(r) \/ SweepCheck(r) \/ SweepWrite(r)
                       \/ Start(r) \/ OpensWait(r)
    \/ ReleaseList \/ Crash

Fairness ==
    /\ \A r \in Runs : WF_vars(TriggerWrite(r)) /\ WF_vars(ReleaseWrite(r))
                       /\ WF_vars(SweepCheck(r)) /\ WF_vars(SweepWrite(r))
    /\ WF_vars(ReleaseList)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ met \in [Runs -> BOOLEAN]
    /\ seen \in [Runs -> {"unread", "met", "unmet"}]
    /\ st \in [Runs -> {"none", "waiting", "queued", "running"}]
    /\ started \in [Runs -> BOOLEAN]
    /\ owed \subseteq Runs /\ pass \subseteq Runs /\ swept \subseteq Runs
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
