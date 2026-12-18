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
    WorkflowAdmits, \* a workflow trigger takes the admission lock and counts, as a fire does
    Children,   \* timer batches that start the child run of a workflow invoke (store.StartWorkflowChild)
    ChildAdmits, \* a child start takes the admission lock and counts, as a trigger does
    FailAtQuota, \* a child start at the quota fails its step at once instead of waiting for its timeout
    PeriodLimit, \* the project's daily or monthly run limit: runs created, ended or not
    ChildCounts, \* a child that starts counts on the runs meter, as every other run does
    MaxEnds     \* runs that end, each freeing a place of the quota

Txs == Fires \cup Triggers \cup Workflows \cup Children
None == "none"

VARIABLES
    runs,    \* runs counted against the quota, committed or not yet
    lockA,   \* holder of the project's admission advisory lock
    lockR,   \* holder of the project's settings row
    seen,    \* the count each transaction read
    pc,
    timedOut, \* the invoke of a child start passed its own timeout or the run's deadline
    ends,    \* runs that ended so far
    counted  \* the runs meter of the period

vars == <<runs, lockA, lockR, seen, pc, timedOut, ends, counted>>

Init ==
    /\ runs = 0 /\ lockA = None /\ lockR = None
    /\ seen = [t \in Txs |-> 0]
    /\ pc = [t \in Txs |-> "start"]
    /\ timedOut = [t \in Children |-> FALSE]
    /\ ends = 0 /\ counted = 0

\* Fire: pg_advisory_xact_lock(cronAdmissionLockID(project)).
FireLock(t) ==
    /\ t \in Fires \cup (IF WorkflowAdmits THEN Workflows ELSE {}) \cup (IF ChildAdmits THEN Children ELSE {})
    /\ pc[t] = "start" /\ lockA = None
    /\ lockA' = t /\ pc' = [pc EXCEPT ![t] = "locked"]
    /\ UNCHANGED <<runs, lockR, seen, timedOut, ends, counted>>

\* Trigger: LockAdmissionRows, first the advisory lock when SharedLock, then the row.
TriggerLockA(t) ==
    /\ t \in Triggers /\ pc[t] = "start" /\ SharedLock /\ lockA = None
    /\ lockA' = t /\ pc' = [pc EXCEPT ![t] = "hasA"]
    /\ UNCHANGED <<runs, lockR, seen, timedOut, ends, counted>>

TriggerLockR(t) ==
    /\ t \in Triggers
    /\ ((pc[t] = "start" /\ ~SharedLock) \/ pc[t] = "hasA")
    /\ lockR = None
    /\ lockR' = t /\ pc' = [pc EXCEPT ![t] = "locked"]
    /\ UNCHANGED <<runs, lockA, seen, timedOut, ends, counted>>

\* The code today: a workflow trigger inserts its run with no lock and no count; the run is counted with the
\* project's queued runs (CountProjectQueuedRuns reads every kind) by the job triggers that come after it.
WorkflowInsert(t) ==
    /\ t \in Workflows /\ ~WorkflowAdmits /\ pc[t] = "start"
    /\ runs' = runs + 1 /\ counted' = counted + 1 /\ pc' = [pc EXCEPT ![t] = "committing"]
    /\ UNCHANGED <<lockA, lockR, seen, timedOut, ends>>

\* checkCounts, on the transaction.
Count(t) ==
    /\ pc[t] = "locked"
    /\ seen' = [seen EXCEPT ![t] = runs]
    /\ pc' = [pc EXCEPT ![t] = "counted"]
    /\ UNCHANGED <<runs, lockA, lockR, timedOut, ends, counted>>

\* The run is inserted and counted on the meter when the count was under the quota and the period has room, else
\* refused. usage.Service.Admit checks and counts in one step (specs/usagelease).
Insert(t) ==
    /\ pc[t] = "counted" /\ t \notin Children
    /\ IF seen[t] < Quota /\ counted < PeriodLimit
         THEN runs' = runs + 1 /\ counted' = counted + 1
         ELSE UNCHANGED <<runs, counted>>
    /\ pc' = [pc EXCEPT ![t] = "committing"]
    /\ UNCHANGED <<lockA, lockR, seen, timedOut, ends>>

\* Commit or roll back releases both locks.
Commit(t) ==
    /\ pc[t] = "committing"
    /\ lockA' = IF lockA = t THEN None ELSE lockA
    /\ lockR' = IF lockR = t THEN None ELSE lockR
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<runs, seen, timedOut, ends, counted>>

\* The child of an invoke, under the lock: started when the count was under the quota. At the quota the batch
\* rearms the invoke timer 1 s doubling to 60 s (store.StartWorkflowChild, workflowChildRetryAt) and commits; the
\* step fails with strait.quota_exceeded only once its own timeout or the run's deadline passed. Under the quota the
\* child counts on the runs meter (workflows.startCounted); when the period has no room it is rolled back and its
\* step fails at once, because no run that ends gives the period room.
ChildDecide(t) ==
    /\ t \in Children /\ pc[t] = "counted"
    /\ IF seen[t] < Quota
         THEN IF ChildCounts /\ counted >= PeriodLimit
                THEN /\ UNCHANGED <<runs, counted>> /\ pc' = [pc EXCEPT ![t] = "failedC"]
                ELSE /\ runs' = runs + 1 /\ pc' = [pc EXCEPT ![t] = "startedC"]
                     /\ counted' = IF ChildCounts THEN counted + 1 ELSE counted
         ELSE /\ UNCHANGED <<runs, counted>>
              /\ pc' = [pc EXCEPT ![t] = IF FailAtQuota \/ timedOut[t] THEN "failedC" ELSE "retryC"]
    /\ UNCHANGED <<lockA, lockR, seen, timedOut, ends>>

\* The code before: the batch started the child with no admission lock and no count.
ChildInsert(t) ==
    /\ t \in Children /\ ~ChildAdmits /\ pc[t] = "start"
    /\ runs' = runs + 1 /\ pc' = [pc EXCEPT ![t] = "startedC"]
    /\ counted' = IF ChildCounts THEN counted + 1 ELSE counted
    /\ UNCHANGED <<lockA, lockR, seen, timedOut, ends>>

\* The batch of a child commits and releases its lock. A retry fires again when its timer is due.
ChildCommit(t) ==
    /\ t \in Children /\ pc[t] \in {"startedC", "retryC", "failedC"}
    /\ lockA' = IF lockA = t THEN None ELSE lockA
    /\ pc' = [pc EXCEPT ![t] = CASE pc[t] = "startedC" -> "done"
                                  [] pc[t] = "failedC" -> "failed"
                                  [] OTHER -> "waiting"]
    /\ UNCHANGED <<runs, lockR, seen, timedOut, ends, counted>>

ChildRetry(t) ==
    /\ t \in Children /\ pc[t] = "waiting"
    /\ pc' = [pc EXCEPT ![t] = "start"]
    /\ UNCHANGED <<runs, lockA, lockR, seen, timedOut, ends, counted>>

\* The invoke's own timeout or the run's deadline passes while the child waits for a place.
ChildTimeout(t) ==
    /\ t \in Children /\ ~timedOut[t] /\ pc[t] \in {"start", "waiting"}
    /\ timedOut' = [timedOut EXCEPT ![t] = TRUE]
    /\ UNCHANGED <<runs, lockA, lockR, seen, pc, ends, counted>>

\* A counted run ends and frees its place.
End ==
    /\ ends < MaxEnds /\ runs > 0
    /\ runs' = runs - 1 /\ ends' = ends + 1
    /\ UNCHANGED <<lockA, lockR, seen, pc, timedOut, counted>>

Finished == /\ \A t \in Txs : pc[t] \in {"done", "failed"} /\ UNCHANGED vars

Next == (\E t \in Txs : FireLock(t) \/ TriggerLockA(t) \/ TriggerLockR(t) \/ WorkflowInsert(t)
                         \/ Count(t) \/ Insert(t) \/ Commit(t)
                         \/ ChildDecide(t) \/ ChildInsert(t) \/ ChildCommit(t) \/ ChildRetry(t) \/ ChildTimeout(t))
     \/ End \/ Finished

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ runs \in 0..Cardinality(Txs) /\ counted \in 0..Cardinality(Txs)
    /\ pc \in [Txs -> {"start", "hasA", "locked", "counted", "committing", "done",
                       "startedC", "retryC", "failedC", "waiting", "failed"}]

NeverOverQuota == runs <= Quota

\* Every run that was created counts on the meter once, and the meter never passes the limit of the period.
EachRunCounts == counted = runs + ends
NeverPastPeriod == runs + ends <= PeriodLimit

\* The step of an invoke fails only when the period has no room, or once its own timeout or the run's deadline passed.
FailsOnlyAtTimeout ==
    \A t \in Children : pc[t] \in {"failedC", "failed"} => timedOut[t] \/ counted = PeriodLimit
===============================================================================
