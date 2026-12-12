------------------------------ MODULE WorkflowRun -----------------------------
(***************************************************************************)
(* A workflow run and its step runs, as the engine moves them. Step b      *)
(* depends on step a. Every move of the code is a step here, so a move the *)
(* domain tables do not list shows up as a violation of WfMovesLegal or    *)
(* StepMovesLegal. README.md maps every action to the code.                *)
(*                                                                         *)
(* The tables are WorkflowFSM and StepRunFSM, shared with every spec and   *)
(* compared with internal/domain by TestSpecsWorkflowFSMsMatchDomain.      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, WorkflowFSM, StepRunFSM

CONSTANTS
    AKind,          \* what step a is: "job" (a job run) or "wait" (approval, event, sleep)
    Policy,         \* on_failure of step a: "fail_workflow", "skip_dependents" or "continue"
    Pauses,         \* how many times an operator pauses the run
    WaitTimeouts,   \* TRUE: a waiting step can fail (approval, event or sleep timeout)
    Retries,        \* how many times an operator retries a step that ended (the retry and replay routes)
    ReopensRun,     \* TRUE: a retry takes a failed or timed out run back to running
    FailsPausedRuns, \* TRUE: a step that fails while the run is paused fails the run
    Reconcile,      \* TRUE: the stalled-run pass reconciles a running run whose steps are all final
    Compensate,     \* TRUE: a failed or timed out run can compensate
    ExpireRuns,     \* TRUE: the reaper times out a running or paused run
    CancelsSteps    \* TRUE: ending a run cancels the steps still open

VARIABLES
    wr,        \* workflow_runs.status
    sr,        \* sr[s]: workflow_step_runs.status of step s
    due,       \* a completion check is owed to the run (the callback that moved a step calls it)
    paused,    \* pauses used so far
    retried    \* retries used so far

vars == <<wr, sr, due, paused, retried>>

Steps == {"a", "b"}
Kind(s) == IF s = "a" THEN AKind ELSE "job"
PolicyOf(s) == IF s = "a" THEN Policy ELSE "fail_workflow"

AllFinal == \A s \in Steps : sr[s] \in FinalSRStates

\* CancelNonTerminalStepRuns: every step not final becomes canceled.
CancelOpen(f) == [s \in Steps |-> IF f[s] \in OpenSRStates /\ CancelsSteps THEN "canceled" ELSE f[s]]

\* hasBlockingFailedStep: a failed step whose policy fails the workflow.
Blocking == \E s \in Steps : sr[s] = "failed" /\ PolicyOf(s) = "fail_workflow"

Init ==
    /\ wr = "pending"
    /\ sr = [s \in Steps |-> "pending"]
    /\ due = FALSE /\ paused = 0 /\ retried = 0

\* Engine.StartWorkflow: pending -> running.
Start ==
    /\ wr = "pending" /\ wr' = "running"
    /\ UNCHANGED <<sr, due, paused, retried>>

\* startStep, for a step whose dependencies are done and a run that is running: a job step
\* becomes running once its job run is enqueued, a wait step becomes waiting.
DepsMet(s) == s = "a" \/ sr["a"] = "completed" \/ (sr["a"] = "failed" /\ Policy = "continue")

Begin(s) ==
    /\ wr = "running" /\ sr[s] = "pending" /\ DepsMet(s)
    /\ sr' = [sr EXCEPT ![s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"]
    /\ UNCHANGED <<wr, due, paused, retried>>

\* OnJobRunTerminal, an event received, a sleep over, an approval granted: the step completes and
\* its progression owes the run a completion check.
StepOk(s) ==
    /\ sr[s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"
    /\ sr' = [sr EXCEPT ![s] = "completed"]
    /\ due' = TRUE
    /\ UNCHANGED <<wr, paused, retried>>

\* handleFailedStep, by the step's on_failure policy.
FailEnd(s) ==
    LET failed == [sr EXCEPT ![s] = "failed"] IN
    \/ /\ PolicyOf(s) = "fail_workflow"
       \* failWorkflowAndCancel moves a running or paused run to failed, cancels the open steps,
       \* and does not call checkWorkflowCompletion.
       /\ wr' = IF wr = "running" \/ (FailsPausedRuns /\ wr = "paused") THEN "failed" ELSE wr
       /\ sr' = CancelOpen(failed)
       /\ UNCHANGED due
    \/ /\ PolicyOf(s) = "skip_dependents"
       /\ sr' = [t \in Steps |-> IF t = "b" /\ s = "a" /\ failed[t] \in {"pending", "waiting"}
                                 THEN "skipped" ELSE failed[t]]
       /\ due' = TRUE /\ UNCHANGED wr
    \/ /\ PolicyOf(s) = "continue"
       /\ sr' = failed /\ due' = TRUE /\ UNCHANGED wr

\* The job run of a running step ends failed, timed out or canceled.
JobFails(s) ==
    /\ Kind(s) = "job" /\ sr[s] = "running"
    /\ FailEnd(s)
    /\ UNCHANGED <<paused, retried>>

\* The timer driver's approval and event timeouts (TimerDriver.apply) and the canceled event
\* trigger fail the step run of a step that is waiting.
WaitFails(s) ==
    /\ WaitTimeouts /\ Kind(s) = "wait" /\ sr[s] = "waiting"
    /\ FailEnd(s)
    /\ UNCHANGED <<paused, retried>>

\* checkWorkflowCompletion: no open step left, so the run completes, or fails when a failed step
\* blocks. A run that is no longer running or paused is left alone.
Check ==
    /\ due /\ due' = FALSE
    /\ IF wr \in {"running", "paused"} /\ AllFinal
          THEN wr' = IF Blocking THEN "failed" ELSE "completed"
          ELSE UNCHANGED wr
    /\ UNCHANGED <<sr, paused, retried>>

\* ReconcileWorkflowRun, from the reaper's stalled-run pass: a running run is closed when every
\* step is final.
Reconcile_ ==
    /\ Reconcile /\ wr = "running" /\ AllFinal
    /\ wr' = IF Blocking THEN "failed" ELSE "completed"
    /\ UNCHANGED <<sr, due, paused, retried>>

\* The pause and resume routes.
Pause ==
    /\ paused < Pauses /\ wr = "running"
    /\ wr' = "paused" /\ paused' = paused + 1
    /\ UNCHANGED <<sr, due, retried>>

\* ResumeWorkflowRun: paused -> running, then the runnable steps start. It does not check completion.
Resume ==
    /\ wr = "paused" /\ wr' = "running"
    /\ UNCHANGED <<sr, due, paused, retried>>

\* The cancel route: any run that is not over, and the steps still open.
Cancel ==
    /\ wr \in {"pending", "running", "paused", "compensating"}
    /\ wr' = "canceled" /\ sr' = CancelOpen(sr)
    /\ UNCHANGED <<due, paused, retried>>

\* TimerDriver.timeOutWorkflow: a workflow_timeout timer ends running and paused runs.
Expire ==
    /\ ExpireRuns /\ wr \in {"running", "paused"}
    /\ wr' = "timed_out" /\ sr' = CancelOpen(sr)
    /\ UNCHANGED <<due, paused, retried>>

\* The compensation route and the callback of the compensation jobs.
BeginCompensation ==
    /\ Compensate /\ wr \in {"failed", "timed_out"}
    /\ wr' = "compensating"
    /\ UNCHANGED <<sr, due, paused, retried>>

EndCompensation ==
    /\ wr = "compensating"
    /\ wr' \in {"compensated", "compensation_failed"}
    /\ UNCHANGED <<sr, due, paused, retried>>

\* handleRetryWorkflowStep and handleReplayWorkflowSubtree, through StepCallback.ReopenSteps: a
\* failed or timed out run goes back to running, and a step that ended goes back to pending. A
\* run that completed, was canceled or compensated is not reopened. A step whose dependencies
\* are not done is not retried, and one whose dependents already ran is not retried alone: the
\* replay route resets the subtree.
Retry(s) ==
    /\ retried < Retries /\ sr[s] \in FinalSRStates /\ DepsMet(s)
    /\ wr \in {"failed", "timed_out", "paused", "running"}
    /\ (s = "b" \/ sr["b"] \in {"pending", "canceled", "skipped"})
    /\ wr' = IF ReopensRun /\ wr \in {"failed", "timed_out"} THEN "running" ELSE wr
    /\ sr' = [sr EXCEPT ![s] = "pending"]
    /\ retried' = retried + 1
    /\ UNCHANGED <<due, paused>>

Next ==
    \/ Start \/ Check \/ Reconcile_ \/ Pause \/ Resume \/ Cancel \/ Expire
    \/ BeginCompensation \/ EndCompensation
    \/ \E s \in Steps : Begin(s) \/ StepOk(s) \/ JobFails(s) \/ WaitFails(s) \/ Retry(s)

Fairness ==
    /\ WF_vars(Start) /\ WF_vars(Check) /\ WF_vars(Reconcile_) /\ WF_vars(Resume)
    /\ \A s \in Steps : WF_vars(Begin(s)) /\ WF_vars(StepOk(s)) /\ WF_vars(JobFails(s))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ wr \in WfStates
    /\ sr \in [Steps -> SRStates]
    /\ due \in BOOLEAN /\ paused \in 0..Pauses /\ retried \in 0..Retries

\* Every write of the workflow run is an edge of the table, and so is every write of a step run,
\* except that a retry takes an ended step back to pending (SRReopens).
WfMovesLegal == [][WfStep(wr, wr')]_vars
StepMovesLegal ==
    [][\/ \A s \in Steps : SRStep(sr[s], sr'[s])
       \/ \E s \in Steps : Retry(s) /\ SRReopen(sr[s], sr'[s])]_vars

\* A run that is over holds no open step.
NoOpenStepInEndedRun == wr \in TerminalWfStates \cup {"compensating"} => AllFinal

\* A run that is paused has a step to resume, or a completion check owed that ends it.
PausedRunHasWork == wr = "paused" => (~AllFinal \/ due)

\* A running run ends, under fair steps, fair completion checks and the stalled-run pass.
WorkflowEnds == (wr = "running") ~> (wr \in TerminalWfStates)

=============================================================================
