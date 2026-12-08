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
    Guards          \* "check": a release re-checks the dependencies

VARIABLES
    met,        \* met[r]: the run r depends on has ended with the condition
    seen,       \* what r's trigger read at the gate: "unread", "met" or "unmet"
    st,         \* st[r]: runs.state of r: "none", "waiting" or "queued"
    owed,       \* ended dependencies whose post-commit release has not run
    pass,       \* the release pass between its list and its writes
    swept,      \* the sweep between a run it found met and its write
    crashes,
    early       \* history: a run was queued with its dependencies unmet

vars == <<met, seen, st, owed, pass, swept, crashes, early>>

RunOrder == CHOOSE f \in [Runs -> 1..Cardinality(Runs)] : \A a, b \in Runs : a # b => f[a] # f[b]

Init ==
    /\ met = [r \in Runs |-> FALSE]
    /\ seen = [r \in Runs |-> "unread"]
    /\ st = [r \in Runs |-> "none"]
    /\ owed = {} /\ pass = {} /\ swept = {} /\ crashes = 0 /\ early = FALSE

\* triggerDependenciesSatisfied: AreJobDependenciesSatisfied inside the guard
\* transaction. Without TriggerRace it is the same transaction as the insert and
\* the dependency's commit is ordered wholly before or after both.
TriggerRead(r) ==
    /\ seen[r] = "unread" /\ TriggerRace
    /\ seen' = [seen EXCEPT ![r] = IF met[r] THEN "met" ELSE "unmet"]
    /\ UNCHANGED <<met, st, owed, pass, swept, crashes, early>>

\* Trigger: runs.Triggerer.Trigger -> createWaiting, or EnqueueInTx when met.
TriggerWrite(r) ==
    /\ st[r] = "none"
    /\ IF TriggerRace
          THEN /\ seen[r] # "unread"
               /\ st' = [st EXCEPT ![r] = IF seen[r] = "met" THEN "queued" ELSE "waiting"]
          ELSE st' = [st EXCEPT ![r] = IF met[r] THEN "queued" ELSE "waiting"]
    /\ UNCHANGED <<met, seen, owed, pass, swept, crashes, early>>

\* A dependency run reaches a final state: the executor, the reaper or the API
\* commits it, and then calls workflow.OnJobRunTerminal.
DepEnds(r) ==
    /\ ~met[r]
    /\ met' = [met EXCEPT ![r] = TRUE]
    /\ owed' = owed \cup {r}
    /\ UNCHANGED <<seen, st, pass, swept, crashes, early>>

\* The process dies after the commit and before OnJobRunTerminal runs, or in the
\* middle of a pass or of a sweep.
Crash ==
    /\ crashes < Crashes /\ (owed # {} \/ pass # {} \/ swept # {})
    /\ crashes' = crashes + 1
    /\ owed' = {} /\ pass' = {} /\ swept' = {}
    /\ UNCHANGED <<met, seen, st, early>>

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
    /\ UNCHANGED <<met, seen, st, swept, crashes, early>>

\* AreJobDependenciesSatisfied, then UpdateRunStatus(waiting, queued).
ReleaseWrite(r) ==
    /\ r \in pass
    /\ pass' = pass \ {r}
    /\ IF st[r] = "waiting" /\ ("check" \in Guards => met[r])
          THEN /\ st' = [st EXCEPT ![r] = "queued"]
               /\ early' = (early \/ ~met[r])
          ELSE UNCHANGED <<st, early>>
    /\ UNCHANGED <<met, seen, owed, swept, crashes>>

\* The sweep (DependencyRelease): it pages every held run by (created_at, id), so no
\* window hides a run, and asks AreJobDependenciesSatisfied about each. Its read
\* and its write are two steps, and a stop between them loses the read.
SweepCheck(r) ==
    /\ Sweep /\ st[r] = "waiting" /\ r \notin swept
    /\ ("check" \notin Guards \/ met[r])
    /\ swept' = swept \cup {r}
    /\ UNCHANGED <<met, seen, st, owed, pass, crashes, early>>

\* UpdateRunStatus(waiting, queued) is fenced on the state, so a run that left
\* waiting since the read is left alone.
SweepWrite(r) ==
    /\ r \in swept
    /\ swept' = swept \ {r}
    /\ IF st[r] = "waiting"
          THEN /\ st' = [st EXCEPT ![r] = "queued"]
               /\ early' = (early \/ ~met[r])
          ELSE UNCHANGED <<st, early>>
    /\ UNCHANGED <<met, seen, owed, pass, crashes>>

Next ==
    \/ \E r \in Runs : TriggerRead(r) \/ TriggerWrite(r) \/ DepEnds(r)
                       \/ ReleaseWrite(r) \/ SweepCheck(r) \/ SweepWrite(r)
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
    /\ st \in [Runs -> {"none", "waiting", "queued"}]
    /\ owed \subseteq Runs /\ pass \subseteq Runs /\ swept \subseteq Runs
    /\ crashes \in 0..Crashes

\* The run row only takes edges of the run move table: a held run is created in
\* waiting and moves to queued.
RunMovesLegal ==
    [][\A r \in Runs : st'[r] = st[r] \/ st[r] = "none" \/ RunStep(st[r], st'[r])]_vars

\* A held run is queued only when what it waits for has happened.
NeverQueuedEarly == ~early

\* A held run whose dependencies are met is queued, whatever order things happen
\* in and wherever a process stopped.
HeldRunsRelease == \A r \in Runs : (st[r] = "waiting" /\ met[r]) ~> (st[r] = "queued")

=============================================================================
