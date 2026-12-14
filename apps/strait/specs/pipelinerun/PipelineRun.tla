------------------------------ MODULE PipelineRun -----------------------------
(***************************************************************************)
(* A pipeline run as a row of runs, with its step runs and its undo. Step  *)
(* b depends on step a. Every move of the engine is a step here, so a move *)
(* the domain tables do not list shows up as a violation of RunMovesLegal, *)
(* StepMovesLegal or UndoMovesLegal. README.md maps every action to code.  *)
(*                                                                         *)
(* The tables are RunFSM (the part of pipelines) and StepRunFSM, shared    *)
(* with every spec and compared with internal/domain by                    *)
(* TestSpecsRunFSMMatchesDomain and TestSpecsPipelineFSMsMatchDomain.      *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, RunFSM, StepRunFSM

CONSTANTS
    AKind,          \* what step a is: "job" (a job run) or "wait" (approval, event, sleep)
    Policy,         \* on_failure of step a: "fail_pipeline", "skip_dependents" or "continue"
    Pauses,         \* how many times an operator pauses the run
    WaitTimeouts,   \* TRUE: a waiting step can fail (approval, event or sleep timeout)
    Retries,        \* how many times an operator asks for a retry or a replay
    Reconcile,      \* TRUE: the stalled-run pass reconciles a running run whose steps are all final
    Undoes,         \* TRUE: a run that ended without completing can have an undo
    ExpireRuns,     \* TRUE: the timer times out a running or paused run
    \* The rules. Each Broken configuration turns one off.
    FailsPausedRuns, \* a step that fails while the run is paused fails the run
    CancelsSteps,    \* ending a run cancels the steps still open
    RetryIsNewRun,   \* a retry makes a new linked run and leaves this one final
    CancelKeepsUndo, \* a cancel of a run whose undo runs changes nothing
    UndoIsOpen,      \* retention and the project delete keep a run whose undo runs
    KindFence        \* the loops that queue job runs leave a pipeline run alone

VARIABLES
    run,       \* runs.state
    undo,      \* runs.undo_state, "none" for NULL
    sr,        \* sr[s]: pipeline_step_runs.status of step s
    due,       \* a completion check is owed to the run (the callback that moved a step calls it)
    kept,      \* FALSE: retention deleted the run
    paused,    \* pauses used so far
    retried    \* retries used so far

vars == <<run, undo, sr, due, kept, paused, retried>>

Steps == {"a", "b"}
Kind(s) == IF s = "a" THEN AKind ELSE "job"
PolicyOf(s) == IF s = "a" THEN Policy ELSE "fail_pipeline"

AllFinal == \A s \in Steps : sr[s] \in FinalSRStates
Open == run \in {"running", "paused"}

\* CancelNonTerminalStepRuns: every step not final becomes canceled.
CancelOpen(f) == [s \in Steps |-> IF f[s] \in OpenSRStates /\ CancelsSteps THEN "canceled" ELSE f[s]]

\* hasBlockingFailedStep: a failed step whose policy fails the pipeline.
Blocking == \E s \in Steps : sr[s] = "failed" /\ PolicyOf(s) = "fail_pipeline"

\* The run is inserted running, in one statement with its steps.
Init ==
    /\ run = "running" /\ undo = "none"
    /\ sr = [s \in Steps |-> "pending"]
    /\ due = FALSE /\ kept = TRUE /\ paused = 0 /\ retried = 0

\* startStep, for a step whose dependencies are done and a run that is running: a job step
\* becomes running once its job run is enqueued, a wait step becomes waiting.
DepsMet(s) == s = "a" \/ sr["a"] = "completed" \/ (sr["a"] = "failed" /\ Policy = "continue")

Begin(s) ==
    /\ run = "running" /\ sr[s] = "pending" /\ DepsMet(s)
    /\ sr' = [sr EXCEPT ![s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"]
    /\ UNCHANGED <<run, undo, due, kept, paused, retried>>

\* OnJobRunTerminal, an event received, a sleep over, an approval granted: the step completes and
\* its progression owes the run a completion check.
StepOk(s) ==
    /\ sr[s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"
    /\ sr' = [sr EXCEPT ![s] = "completed"]
    /\ due' = TRUE
    /\ UNCHANGED <<run, undo, kept, paused, retried>>

\* handleFailedStep, by the step's on_failure policy.
FailEnd(s) ==
    LET failed == [sr EXCEPT ![s] = "failed"] IN
    \/ /\ PolicyOf(s) = "fail_pipeline"
       \* failPipelineAndCancel moves a running or paused run to failed, cancels the open steps,
       \* and does not call checkPipelineCompletion.
       /\ run' = IF run = "running" \/ (FailsPausedRuns /\ run = "paused") THEN "failed" ELSE run
       /\ sr' = CancelOpen(failed)
       /\ UNCHANGED due
    \/ /\ PolicyOf(s) = "skip_dependents"
       /\ sr' = [t \in Steps |-> IF t = "b" /\ s = "a" /\ failed[t] \in {"pending", "waiting"}
                                 THEN "skipped" ELSE failed[t]]
       /\ due' = TRUE /\ UNCHANGED run
    \/ /\ PolicyOf(s) = "continue"
       /\ sr' = failed /\ due' = TRUE /\ UNCHANGED run

\* The job run of a running step ends failed, timed out or canceled.
JobFails(s) ==
    /\ Kind(s) = "job" /\ sr[s] = "running"
    /\ FailEnd(s)
    /\ UNCHANGED <<undo, kept, paused, retried>>

\* The timer driver's approval and event timeouts (TimerDriver.apply) and the canceled event
\* trigger fail the step run of a step that is waiting.
WaitFails(s) ==
    /\ WaitTimeouts /\ Kind(s) = "wait" /\ sr[s] = "waiting"
    /\ FailEnd(s)
    /\ UNCHANGED <<undo, kept, paused, retried>>

\* checkPipelineCompletion: no open step left, so the run completes, or fails when a failed step
\* blocks. A run that is over is left alone.
Check ==
    /\ due /\ due' = FALSE
    /\ IF Open /\ AllFinal
          THEN run' = IF Blocking THEN "failed" ELSE "completed"
          ELSE UNCHANGED run
    /\ UNCHANGED <<undo, sr, kept, paused, retried>>

\* ReconcilePipelineRun, from the reaper's stalled-run pass: a running run is closed when every
\* step is final.
Reconcile_ ==
    /\ Reconcile /\ run = "running" /\ AllFinal
    /\ run' = IF Blocking THEN "failed" ELSE "completed"
    /\ UNCHANGED <<undo, sr, due, kept, paused, retried>>

\* The pause and resume routes.
Pause ==
    /\ paused < Pauses /\ run = "running"
    /\ run' = "paused" /\ paused' = paused + 1
    /\ UNCHANGED <<undo, sr, due, kept, retried>>

\* ResumePipelineRun: paused -> running, then the runnable steps start. It does not check completion.
Resume ==
    /\ run = "paused" /\ run' = "running"
    /\ UNCHANGED <<undo, sr, due, kept, paused, retried>>

\* The cancel route: a run that is open, and the steps still open. A run that is over is final,
\* also while its undo runs.
Cancel ==
    /\ Open \/ (~CancelKeepsUndo /\ undo = "running")
    /\ run' = "canceled" /\ sr' = CancelOpen(sr)
    /\ undo' = IF undo = "running" THEN "failed" ELSE undo
    /\ UNCHANGED <<due, kept, paused, retried>>

\* TimerDriver.timeOutPipeline: a pipeline_timeout timer ends running and paused runs.
Expire ==
    /\ ExpireRuns /\ Open
    /\ run' = "timed_out" /\ sr' = CancelOpen(sr)
    /\ UNCHANGED <<undo, due, kept, paused, retried>>

\* The compensation route, or a cancel, starts the undo beside the final state. It fails at once
\* when it cannot start.
BeginUndo ==
    /\ Undoes /\ kept /\ run \in UndoneStates /\ undo = "none"
    /\ undo' \in {"running", "failed"}
    /\ UNCHANGED <<run, sr, due, kept, paused, retried>>

\* The callback of the undo jobs.
EndUndo ==
    /\ kept /\ undo = "running"
    /\ undo' \in {"done", "failed"}
    /\ UNCHANGED <<run, sr, due, kept, paused, retried>>

\* The retry and replay routes. The new linked run is a row of its own, outside this model.
Retry(s) ==
    /\ retried < Retries /\ kept /\ sr[s] \in FinalSRStates
    /\ run \in {"failed", "timed_out"}
    /\ retried' = retried + 1
    /\ IF RetryIsNewRun THEN UNCHANGED <<run, sr>>
                        ELSE run' = "running" /\ sr' = [sr EXCEPT ![s] = "pending"]
    /\ UNCHANGED <<undo, due, kept, paused>>

\* Retention and the delete of a project take a run that is over.
Delete ==
    /\ kept /\ run \in FinalPipelineStates /\ (UndoIsOpen => undo # "running")
    /\ kept' = FALSE
    /\ UNCHANGED <<run, undo, sr, due, paused, retried>>

\* A loop for job runs (a retry that is due, a reschedule, the promoter) that forgets the kind
\* queues the run, and an engine would call it.
JobLoop ==
    /\ ~KindFence /\ run = "running" /\ run' = "queued"
    /\ UNCHANGED <<undo, sr, due, kept, paused, retried>>

Next ==
    \/ Check \/ Reconcile_ \/ Pause \/ Resume \/ Cancel \/ Expire
    \/ BeginUndo \/ EndUndo \/ Delete \/ JobLoop
    \/ \E s \in Steps : Begin(s) \/ StepOk(s) \/ JobFails(s) \/ WaitFails(s) \/ Retry(s)

Fairness ==
    /\ WF_vars(Check) /\ WF_vars(Reconcile_) /\ WF_vars(Resume) /\ WF_vars(EndUndo)
    /\ \A s \in Steps : WF_vars(Begin(s)) /\ WF_vars(StepOk(s)) /\ WF_vars(JobFails(s))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ IsRunState(run) /\ undo \in UndoStates
    /\ sr \in [Steps -> SRStates]
    /\ due \in BOOLEAN /\ kept \in BOOLEAN /\ paused \in 0..Pauses /\ retried \in 0..Retries

\* Every write of the run, of a step run and of the undo is an edge of its table.
RunMovesLegal == [][PipelineStep(run, run')]_vars
StepMovesLegal == [][\A s \in Steps : SRStep(sr[s], sr'[s])]_vars
UndoMovesLegal == [][UndoStep(undo, undo')]_vars

\* A pipeline run is never in a state the queue, a retry or a wake looks for.
NeverInQueue == run \in PipelineStates

\* runs_pipeline_check: only a run that ended without completing has an undo.
UndoAfterEnd == undo # "none" => run \in UndoneStates

\* A run that is over stays as it ended, whatever happens to its undo.
FinalStays == [][(run \in FinalPipelineStates) => (run' = run)]_vars

\* Nothing deletes a run whose undo still needs it.
UndoKeepsRun == undo = "running" => kept

\* A run that is over holds no open step.
NoOpenStepInEndedRun == run \in FinalPipelineStates => AllFinal

\* A run that is paused has a step to resume, or a completion check owed that ends it.
PausedRunHasWork == run = "paused" => (~AllFinal \/ due)

\* A running run ends, under fair steps, fair completion checks and the stalled-run pass, and so
\* does an undo.
PipelineEnds == (run = "running") ~> (run \in FinalPipelineStates)
UndoEnds == (undo = "running") ~> (undo \in {"done", "failed"})

=============================================================================
