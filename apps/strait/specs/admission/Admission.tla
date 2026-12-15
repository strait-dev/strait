------------------------------ MODULE Admission ------------------------------
(***************************************************************************)
(* The last free place of a project's run quota, wanted by schedule fires  *)
(* and by API triggers. Each counts the project's runs and inserts one run *)
(* if the count is under the quota, in a transaction that holds locks.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Fires,      \* schedule fire transactions (lockCronAdmission)
    Triggers,   \* API trigger transactions (runs.Admission.Guard)
    Workflows,  \* workflow trigger transactions (store.TriggerWorkflowRun through Config.RunCreated)
    Quota,
    SharedLock, \* the API takes the project's admission lock before its rows
    WorkflowAdmits \* a workflow trigger takes the admission lock and counts, as a fire does

Txs == Fires \cup Triggers \cup Workflows
None == "none"

VARIABLES
    runs,    \* runs counted against the quota, committed or not yet
    lockA,   \* holder of the project's admission advisory lock
    lockR,   \* holder of the project's settings row
    seen,    \* the count each transaction read
    pc

vars == <<runs, lockA, lockR, seen, pc>>

Init ==
    /\ runs = 0 /\ lockA = None /\ lockR = None
    /\ seen = [t \in Txs |-> 0]
    /\ pc = [t \in Txs |-> "start"]

\* Fire: pg_advisory_xact_lock(cronAdmissionLockID(project)).
FireLock(t) ==
    /\ t \in Fires \cup (IF WorkflowAdmits THEN Workflows ELSE {}) /\ pc[t] = "start" /\ lockA = None
    /\ lockA' = t /\ pc' = [pc EXCEPT ![t] = "locked"]
    /\ UNCHANGED <<runs, lockR, seen>>

\* Trigger: LockAdmissionRows, first the advisory lock when SharedLock, then the row.
TriggerLockA(t) ==
    /\ t \in Triggers /\ pc[t] = "start" /\ SharedLock /\ lockA = None
    /\ lockA' = t /\ pc' = [pc EXCEPT ![t] = "hasA"]
    /\ UNCHANGED <<runs, lockR, seen>>

TriggerLockR(t) ==
    /\ t \in Triggers
    /\ ((pc[t] = "start" /\ ~SharedLock) \/ pc[t] = "hasA")
    /\ lockR = None
    /\ lockR' = t /\ pc' = [pc EXCEPT ![t] = "locked"]
    /\ UNCHANGED <<runs, lockA, seen>>

\* The code today: a workflow trigger inserts its run with no lock and no count; the run is counted with the
\* project's queued runs (CountProjectQueuedRuns reads every kind) by the job triggers that come after it.
WorkflowInsert(t) ==
    /\ t \in Workflows /\ ~WorkflowAdmits /\ pc[t] = "start"
    /\ runs' = runs + 1 /\ pc' = [pc EXCEPT ![t] = "committing"]
    /\ UNCHANGED <<lockA, lockR, seen>>

\* checkCounts, on the transaction.
Count(t) ==
    /\ pc[t] = "locked"
    /\ seen' = [seen EXCEPT ![t] = runs]
    /\ pc' = [pc EXCEPT ![t] = "counted"]
    /\ UNCHANGED <<runs, lockA, lockR>>

\* The run is inserted when the count was under the quota, else refused.
Insert(t) ==
    /\ pc[t] = "counted"
    /\ runs' = IF seen[t] < Quota THEN runs + 1 ELSE runs
    /\ pc' = [pc EXCEPT ![t] = "committing"]
    /\ UNCHANGED <<lockA, lockR, seen>>

\* Commit or roll back releases both locks.
Commit(t) ==
    /\ pc[t] = "committing"
    /\ lockA' = IF lockA = t THEN None ELSE lockA
    /\ lockR' = IF lockR = t THEN None ELSE lockR
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<runs, seen>>

Finished == /\ \A t \in Txs : pc[t] = "done" /\ UNCHANGED vars

Next == (\E t \in Txs : FireLock(t) \/ TriggerLockA(t) \/ TriggerLockR(t) \/ WorkflowInsert(t)
                         \/ Count(t) \/ Insert(t) \/ Commit(t)) \/ Finished

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ runs \in 0..Cardinality(Txs)
    /\ pc \in [Txs -> {"start", "hasA", "locked", "counted", "committing", "done"}]

NeverOverQuota == runs <= Quota
===============================================================================
