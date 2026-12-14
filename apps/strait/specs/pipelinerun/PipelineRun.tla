------------------------------ MODULE PipelineRun -----------------------------
(***************************************************************************)
(* A pipeline run and its step runs, as the engine moves them. Step b      *)
(* depends on step a. Every move of the code is a step here, so a move the *)
(* domain tables do not list shows up as a violation of WfMovesLegal or    *)
(* StepMovesLegal. README.md maps every action to the code.                *)
(*                                                                         *)
(* The tables are PipelineFSM and StepRunFSM, shared with every spec and   *)
(* compared with internal/domain by TestSpecsPipelineFSMsMatchDomain.      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, PipelineFSM, StepRunFSM

CONSTANTS
    AKind,          \* what step a is: "job" (a job run) or "wait" (approval, event, sleep)
    Policy,         \* on_failure of step a: "fail_pipeline", "skip_dependents" or "continue"
    Pauses,         \* how many times an operator pauses the run
    WaitTimeouts,   \* TRUE: a waiting step can fail (approval, event or sleep timeout)
    ReopensRun,     \* TRUE: a retry takes a failed or timed out run back to running, in place of making a new run
    FailsPausedRuns, \* TRUE: a step that fails while the run is paused fails the run
    Reconcile,      \* TRUE: the stalled-run pass reconciles a running run whose steps are all final
    ExpireRuns,     \* TRUE: the reaper times out a running or paused run
    CancelsSteps    \* TRUE: ending a run cancels the steps still open

VARIABLES
    wr,        \* pipeline_runs.status
    sr,        \* sr[s]: pipeline_step_runs.status of step s
    due,       \* a completion check is owed to the run (the callback that moved a step calls it)
    paused     \* pauses used so far

vars == <<wr, sr, due, paused>>

Steps == {"a", "b"}
Kind(s) == IF s = "a" THEN AKind ELSE "job"
PolicyOf(s) == IF s = "a" THEN Policy ELSE "fail_pipeline"

AllFinal == \A s \in Steps : sr[s] \in FinalSRStates

\* CancelNonTerminalStepRuns: every step not final becomes canceled.
CancelOpen(f) == [s \in Steps |-> IF f[s] \in OpenSRStates /\ CancelsSteps THEN "canceled" ELSE f[s]]

\* hasBlockingFailedStep: a failed step whose policy fails the pipeline.
Blocking == \E s \in Steps : sr[s] = "failed" /\ PolicyOf(s) = "fail_pipeline"

\* CreatePipelineRunBootstrap: a run is running from its first write. A run that waits for a place or
\* for an undo is running too, with no step begun.
Init ==
    /\ wr = "running"
    /\ sr = [s \in Steps |-> "pending"]
    /\ due = FALSE /\ paused = 0

\* startStep, for a step whose dependencies are done and a run that is running: a job step
\* becomes running once its job run is enqueued, a wait step becomes waiting.
DepsMet(s) == s = "a" \/ sr["a"] = "completed" \/ (sr["a"] = "failed" /\ Policy = "continue")

Begin(s) ==
    /\ wr = "running" /\ sr[s] = "pending" /\ DepsMet(s)
    /\ sr' = [sr EXCEPT ![s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"]
    /\ UNCHANGED <<wr, due, paused>>

\* OnJobRunTerminal, an event received, a sleep over, an approval granted: the step completes and
\* its progression owes the run a completion check.
StepOk(s) ==
    /\ sr[s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"
    /\ sr' = [sr EXCEPT ![s] = "completed"]
    /\ due' = TRUE
    /\ UNCHANGED <<wr, paused>>

\* handleFailedStep, by the step's on_failure policy.
FailEnd(s) ==
    LET failed == [sr EXCEPT ![s] = "failed"] IN
    \/ /\ PolicyOf(s) = "fail_pipeline"
       \* failPipelineAndCancel moves a running or paused run to failed, cancels the open steps,
       \* and does not call checkPipelineCompletion.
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
    /\ UNCHANGED paused

\* The timer driver's approval and event timeouts (TimerDriver.apply) and the canceled event
\* trigger fail the step run of a step that is waiting.
WaitFails(s) ==
    /\ WaitTimeouts /\ Kind(s) = "wait" /\ sr[s] = "waiting"
    /\ FailEnd(s)
    /\ UNCHANGED paused

\* checkPipelineCompletion: no open step left, so the run completes, or fails when a failed step
\* blocks. A run that is no longer running or paused is left alone.
Check ==
    /\ due /\ due' = FALSE
    /\ IF wr \in {"running", "paused"} /\ AllFinal
          THEN wr' = IF Blocking THEN "failed" ELSE "completed"
          ELSE UNCHANGED wr
    /\ UNCHANGED <<sr, paused>>

\* ReconcilePipelineRun, from the reaper's stalled-run pass: a running run is closed when every
\* step is final.
Reconcile_ ==
    /\ Reconcile /\ wr = "running" /\ AllFinal
    /\ wr' = IF Blocking THEN "failed" ELSE "completed"
    /\ UNCHANGED <<sr, due, paused>>

\* The pause and resume routes.
Pause ==
    /\ paused < Pauses /\ wr = "running"
    /\ wr' = "paused" /\ paused' = paused + 1
    /\ UNCHANGED <<sr, due>>

\* ResumePipelineRun: paused -> running, then the runnable steps start. It does not check completion.
Resume ==
    /\ wr = "paused" /\ wr' = "running"
    /\ UNCHANGED <<sr, due, paused>>

\* The cancel route: any run that is not over, and the steps still open.
Cancel ==
    /\ wr \in {"running", "paused"}
    /\ wr' = "canceled" /\ sr' = CancelOpen(sr)
    /\ UNCHANGED <<due, paused>>

\* TimerDriver.timeOutPipeline: a pipeline_timeout timer ends running and paused runs.
Expire ==
    /\ ExpireRuns /\ wr \in {"running", "paused"}
    /\ wr' = "timed_out" /\ sr' = CancelOpen(sr)
    /\ UNCHANGED <<due, paused>>

\* Only in a Broken configuration: a retry that takes the run that ended back to running. The code
\* makes a new run linked to it (Engine.RetryPipelineRun, RetryPipelineStep, ReplayPipelineSteps),
\* which starts at Init.
Reopen ==
    /\ ReopensRun /\ wr \in {"failed", "timed_out"}
    /\ wr' = "running"
    /\ UNCHANGED <<sr, due, paused>>

Next ==
    \/ Check \/ Reconcile_ \/ Pause \/ Resume \/ Cancel \/ Expire \/ Reopen
    \/ \E s \in Steps : Begin(s) \/ StepOk(s) \/ JobFails(s) \/ WaitFails(s)

Fairness ==
    /\ WF_vars(Check) /\ WF_vars(Reconcile_) /\ WF_vars(Resume)
    /\ \A s \in Steps : WF_vars(Begin(s)) /\ WF_vars(StepOk(s)) /\ WF_vars(JobFails(s))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ wr \in WfStates
    /\ sr \in [Steps -> SRStates]
    /\ due \in BOOLEAN /\ paused \in 0..Pauses

\* Every write of the pipeline run is an edge of the table, and so is every write of a step run.
WfMovesLegal == [][WfStep(wr, wr')]_vars
StepMovesLegal ==
    [][\A s \in Steps : SRStep(sr[s], sr'[s])]_vars

\* A run that is over holds no open step.
NoOpenStepInEndedRun == wr \in TerminalWfStates => AllFinal

\* A run that is paused has a step to resume, or a completion check owed that ends it.
PausedRunHasWork == wr = "paused" => (~AllFinal \/ due)

\* A running run ends, under fair steps, fair completion checks and the stalled-run pass.
PipelineEnds == (wr = "running") ~> (wr \in TerminalWfStates)

=============================================================================
