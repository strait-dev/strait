-------------------------- MODULE WorkflowRelease --------------------------
\* The release of the runs that the hold policy paused, when a registration brings their code version back:
\* store.ReleaseHeldWorkflowRuns, which releases them in batches, each batch a transaction of its own. Several
\* registrations of the version may release at once, and a process may die between two batches.
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  Runs,          \* the runs pinned to the version
  Regs,          \* the registrations that bring the version back
  BatchSize,     \* releaseBatchSize: the most runs one transaction releases
  MaxKills,      \* registrations that die, or whose batch fails, before they end
  MaxPauses,     \* pauses by a person
  AllBatches     \* a registration takes batches until one comes back short; FALSE: it takes one

VARIABLES
  state,         \* run -> "queued" or "paused"
  held,          \* run -> run_attempts.version_held of its attempt
  pausedBy,      \* run -> who paused it: "none", "hold" or "person"
  pc,            \* registration -> "idle", "loop", "done" or "killed"
  kills, pauses

vars == <<state, held, pausedBy, pc, kills, pauses>>

Held == {r \in Runs : state[r] = "paused" /\ held[r]}
Min(a, b) == IF a < b THEN a ELSE b

Init ==
  /\ state = [r \in Runs |-> "queued"] /\ held = [r \in Runs |-> FALSE] /\ pausedBy = [r \in Runs |-> "none"]
  /\ pc = [g \in Regs |-> "idle"] /\ kills = 0 /\ pauses = 0

\* The end of a call answered with version_gone under the hold policy (store.applyWorkflowVersionGone): the run
\* is paused and version_held is set. Only while the version does not answer, so before any registration of it.
Gone(r) ==
  /\ \A g \in Regs : pc[g] = "idle"
  /\ state[r] = "queued" /\ state' = [state EXCEPT ![r] = "paused"]
  /\ held' = [held EXCEPT ![r] = TRUE] /\ pausedBy' = [pausedBy EXCEPT ![r] = "hold"]
  /\ UNCHANGED <<pc, kills, pauses>>

\* A person pauses a queued run (store.PauseWorkflowRun). The pause sets no version_held.
PersonPause(r) ==
  /\ pauses < MaxPauses /\ pauses' = pauses + 1
  /\ state[r] = "queued" /\ state' = [state EXCEPT ![r] = "paused"]
  /\ pausedBy' = [pausedBy EXCEPT ![r] = "person"]
  /\ UNCHANGED <<held, pc, kills>>

\* A registration of the version committed and starts the release (store.releaseHeldAfterRegistration).
Start(g) ==
  /\ pc[g] = "idle" /\ pc' = [pc EXCEPT ![g] = "loop"]
  /\ UNCHANGED <<state, held, pausedBy, kills, pauses>>

\* One transaction of the release (store.releaseHeldBatch): it locks at most BatchSize held runs
\* (workflowHeldRunsSQL), clears version_held (workflowReleaseAttemptSQL), queues them (workflowResumeQueuedSQL)
\* and announces them. A batch that locked BatchSize runs may leave more, so the release goes on.
Batch(g) ==
  /\ pc[g] = "loop"
  /\ LET n == Min(Cardinality(Held), BatchSize)
     IN \E S \in SUBSET Held :
          /\ Cardinality(S) = n
          /\ state' = [r \in Runs |-> IF r \in S THEN "queued" ELSE state[r]]
          /\ held' = [r \in Runs |-> IF r \in S THEN FALSE ELSE held[r]]
          /\ pausedBy' = [r \in Runs |-> IF r \in S THEN "none" ELSE pausedBy[r]]
          /\ pc' = [pc EXCEPT ![g] = IF n = BatchSize /\ AllBatches THEN "loop" ELSE "done"]
  /\ UNCHANGED <<kills, pauses>>

\* The process dies between two batches, or a batch fails and rolls back. The release is logged and ends; the
\* batches before it stay committed.
Kill(g) ==
  /\ pc[g] = "loop" /\ kills < MaxKills /\ kills' = kills + 1
  /\ pc' = [pc EXCEPT ![g] = "killed"]
  /\ UNCHANGED <<state, held, pausedBy, pauses>>

Next ==
  \/ \E r \in Runs : Gone(r) \/ PersonPause(r)
  \/ \E g \in Regs : Start(g) \/ Batch(g) \/ Kill(g)
Spec == Init /\ [][Next]_vars /\ \A g \in Regs : WF_vars(Start(g)) /\ WF_vars(Batch(g))

-----------------------------------------------------------------------------
TypeOK ==
  /\ state \in [Runs -> {"queued", "paused"}] /\ held \in [Runs -> BOOLEAN]
  /\ pausedBy \in [Runs -> {"none", "hold", "person"}]
  /\ pc \in [Regs -> {"idle", "loop", "done", "killed"}]
\* A registration that ends without a failure leaves no held run behind: it may be the last registration.
NoHeldAfterRelease == (\E g \in Regs : pc[g] = "done") => Held = {}
\* A pause by a person ends only by a person.
PersonPauseStays == \A r \in Runs : pausedBy[r] = "person" => state[r] = "paused"
\* Every held run is released, unless every registration died.
Drains == <>(Held = {} \/ \A g \in Regs : pc[g] = "killed")
\* Every step of a run's state is a move of a code-first run (internal/domain/run_kind_state.go).
RunMovesLegal == [][\A r \in Runs : CodeFirstStep(state[r], state'[r])]_vars
=============================================================================
