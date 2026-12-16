-------------------------- MODULE WorkflowRelease --------------------------
\* The release of the runs that the hold policy paused, when a registration brings their code version back:
\* store.ReleaseHeldWorkflowRuns, which releases them in batches, each batch a transaction of its own. Several
\* registrations of the version may release at once, and a process may die between two batches. A registration
\* that changes the policy of the workflow from hold to move_on releases every held run of the workflow, those of
\* versions that never come back too (store.ReleaseHeldRunsOfWorkflow).
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  Runs,          \* the runs pinned to the version
  Regs,          \* the registrations that bring the version back
  BatchSize,     \* releaseBatchSize: the most runs one transaction releases
  MaxKills,      \* registrations that die, or whose batch fails, before they end
  MaxPauses,     \* pauses by a person
  AllBatches,    \* a registration takes batches until one comes back short; FALSE: it takes one
  MoveOnRegs,    \* the registrations that set the policy to move_on; the others keep it
  OldRuns,       \* the runs pinned to a version that no registration brings back
  ReleaseOnMoveOn, \* a registration under move_on releases the held runs of every version; FALSE: of its own
  HoldRegs,      \* the registrations that set the policy back to hold
  ReadAtStart    \* the end of a call decides with the policy its start read; FALSE: with the one it reads again

VARIABLES
  state,         \* run -> "queued" or "paused"
  held,          \* run -> run_attempts.version_held of its attempt
  pausedBy,      \* run -> who paused it: "none", "hold" or "person"
  pc,            \* registration -> "idle", "loop", "done" or "killed"
  kills, pauses,
  policy,        \* workflows.version_gone_policy: "hold" or "move_on"
  wide,          \* registration -> it releases the held runs of every version of the workflow
  calling,       \* run -> a call of it is out
  seen,          \* run -> the policy its call read when it started (store.GetWorkflowCallRun)
  last           \* the registration that committed last, 0 before any

vars == <<state, held, pausedBy, pc, kills, pauses, policy, wide, calling, seen, last>>

Held == {r \in Runs : state[r] = "paused" /\ held[r]}
Min(a, b) == IF a < b THEN a ELSE b

Init ==
  /\ state = [r \in Runs |-> "queued"] /\ held = [r \in Runs |-> FALSE] /\ pausedBy = [r \in Runs |-> "none"]
  /\ pc = [g \in Regs |-> "idle"] /\ kills = 0 /\ pauses = 0
  /\ policy = "hold" /\ wide = [g \in Regs |-> FALSE]
  /\ calling = [r \in Runs |-> FALSE] /\ seen = [r \in Runs |-> "hold"] /\ last = 0

\* A call of a queued run starts, and reads the policy of the workflow with the run (store.GetWorkflowCallRun).
CallStart(r) ==
  /\ state[r] = "queued" /\ ~calling[r]
  /\ calling' = [calling EXCEPT ![r] = TRUE] /\ seen' = [seen EXCEPT ![r] = policy]
  /\ UNCHANGED <<state, held, pausedBy, pc, kills, pauses, policy, wide, last>>

\* The end of a call answered with version_gone (store.EndWorkflowCall). Under hold the run is paused and
\* version_held is set (store.applyWorkflowVersionGone); under move_on it stays queued for its next call. The end
\* decides with the policy it reads again under the lock of the run and a share lock of the workflow
\* (store.lockWorkflowVersionGonePolicy), which a registration that changes the policy waits for, or that waits
\* for it: so the read and the hold are one step of the model, ordered with Start. A run of a version that a
\* registration brings back is answered so only before any registration; a run of a version that never comes back
\* may be answered so at any time, during a release too.
Gone(r) ==
  /\ calling[r]
  /\ r \in OldRuns \/ \A g \in Regs : pc[g] = "idle"
  /\ calling' = [calling EXCEPT ![r] = FALSE]
  /\ IF (IF ReadAtStart THEN seen[r] ELSE policy) = "hold"
     THEN /\ state' = [state EXCEPT ![r] = "paused"]
          /\ held' = [held EXCEPT ![r] = TRUE] /\ pausedBy' = [pausedBy EXCEPT ![r] = "hold"]
     ELSE UNCHANGED <<state, held, pausedBy>>
  /\ UNCHANGED <<pc, kills, pauses, policy, wide, seen, last>>

\* A person pauses a queued run (store.PauseWorkflowRun). The pause sets no version_held.
PersonPause(r) ==
  /\ pauses < MaxPauses /\ pauses' = pauses + 1
  /\ state[r] = "queued" /\ ~calling[r] /\ state' = [state EXCEPT ![r] = "paused"]
  /\ pausedBy' = [pausedBy EXCEPT ![r] = "person"]
  /\ UNCHANGED <<held, pc, kills, policy, wide, calling, seen, last>>

\* A registration committed, with the policy it sets (store.setWorkflowPolicies), and starts the release
\* (store.releaseHeldAfterRegistration). Under move_on it releases the held runs of every version
\* (workflowHeldRunsOfWorkflowSQL); otherwise those of the version it brings back (workflowHeldRunsSQL).
Start(g) ==
  /\ pc[g] = "idle" /\ pc' = [pc EXCEPT ![g] = "loop"]
  /\ policy' = CASE g \in MoveOnRegs -> "move_on" [] g \in HoldRegs -> "hold" [] OTHER -> policy
  /\ wide' = [wide EXCEPT ![g] = ReleaseOnMoveOn /\ policy' = "move_on"]
  /\ last' = g
  /\ UNCHANGED <<state, held, pausedBy, kills, pauses, calling, seen>>

\* One transaction of the release (store.releaseHeldBatch): it locks at most BatchSize held runs
\* (workflowHeldRunsSQL), clears version_held (workflowReleaseAttemptSQL), queues them (workflowResumeQueuedSQL)
\* and announces them. A batch that locked BatchSize runs may leave more, so the release goes on.
Batch(g) ==
  /\ pc[g] = "loop"
  /\ LET T == IF wide[g] THEN Held ELSE Held \ OldRuns
         n == Min(Cardinality(T), BatchSize)
     IN \E S \in SUBSET T :
          /\ Cardinality(S) = n
          /\ state' = [r \in Runs |-> IF r \in S THEN "queued" ELSE state[r]]
          /\ held' = [r \in Runs |-> IF r \in S THEN FALSE ELSE held[r]]
          /\ pausedBy' = [r \in Runs |-> IF r \in S THEN "none" ELSE pausedBy[r]]
          /\ pc' = [pc EXCEPT ![g] = IF n = BatchSize /\ AllBatches THEN "loop" ELSE "done"]
  /\ UNCHANGED <<kills, pauses, policy, wide, calling, seen, last>>

\* The process dies between two batches, or a batch fails and rolls back. The release is logged and ends; the
\* batches before it stay committed.
Kill(g) ==
  /\ pc[g] = "loop" /\ kills < MaxKills /\ kills' = kills + 1
  /\ pc' = [pc EXCEPT ![g] = "killed"]
  /\ UNCHANGED <<state, held, pausedBy, pauses, policy, wide, calling, seen, last>>

Next ==
  \/ \E r \in Runs : CallStart(r) \/ Gone(r) \/ PersonPause(r)
  \/ \E g \in Regs : Start(g) \/ Batch(g) \/ Kill(g)
Spec == Init /\ [][Next]_vars /\ \A g \in Regs : WF_vars(Start(g)) /\ WF_vars(Batch(g))

-----------------------------------------------------------------------------
TypeOK ==
  /\ state \in [Runs -> {"queued", "paused"}] /\ held \in [Runs -> BOOLEAN]
  /\ pausedBy \in [Runs -> {"none", "hold", "person"}]
  /\ pc \in [Regs -> {"idle", "loop", "done", "killed"}]
  /\ policy \in {"hold", "move_on"} /\ wide \in [Regs -> BOOLEAN]
  /\ calling \in [Runs -> BOOLEAN] /\ seen \in [Runs -> {"hold", "move_on"}] /\ last \in Regs \cup {0}
\* A registration that ends without a failure leaves no held run of its version behind: it may be the last
\* registration.
NoHeldAfterRelease == (\E g \in Regs : pc[g] = "done") => Held \ OldRuns = {}
\* Once the registration that committed last leaves the policy move_on and ends without a failure, no run is held:
\* the policy that held the runs of a version that never comes back no longer applies, nothing else would release
\* them, and a call that ends after it does not hold its run, whatever policy the call read when it started.
NoHeldUnderMoveOn == (last # 0 /\ policy = "move_on" /\ pc[last] = "done") => Held = {}
\* A pause by a person ends only by a person.
PersonPauseStays == \A r \in Runs : pausedBy[r] = "person" => state[r] = "paused"
\* Every held run of the version is released, and under move_on every held run, unless the registrations died.
Drains == <>(\/ Held \ OldRuns = {} /\ (policy = "move_on" => Held = {})
             \/ \A g \in Regs : pc[g] = "killed"
             \/ \E g \in MoveOnRegs : pc[g] = "killed")
\* Every step of a run's state is a move of a code-first run (internal/domain/run_kind_state.go).
RunMovesLegal == [][\A r \in Runs : CodeFirstStep(state[r], state'[r])]_vars
=============================================================================
