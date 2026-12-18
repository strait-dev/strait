------------------------------ MODULE PipelineRun -----------------------------
(***************************************************************************)
(* A pipeline run as a row of runs, with its step runs and its undo. The   *)
(* steps a, b and c form a chain: b depends on a, c on b. Every move of    *)
(* the engine is a step here, so a move the domain tables do not list      *)
(* shows up as a violation of RunMovesLegal, StepMovesLegal or             *)
(* UndoMovesLegal. README.md maps every action to code.                    *)
(*                                                                         *)
(* The tables are RunFSM (the part of pipelines) and StepRunFSM, shared    *)
(* with every spec and compared with internal/domain by                    *)
(* TestSpecsRunFSMMatchesDomain and TestSpecsPipelineFSMsMatchDomain.      *)
(*                                                                         *)
(* A step run that has not started is pending when it was ready when it    *)
(* was stored and waiting otherwise: waiting for its dependencies or for a *)
(* limit of the run. A step that started waits (waiting, with a start      *)
(* time: begun) for an approval, an event, a sleep or the approval of its  *)
(* cost, or runs its job (running).                                        *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, RunFSM, StepRunFSM

CONSTANTS
    AKind,          \* what step a is: "job" (a job run) or "wait" (approval, event, sleep)
    Policy,         \* on_failure of step a: "fail_pipeline", "skip_dependents" or "continue"
    Pauses,         \* how many times an operator pauses the run
    WaitTimeouts,   \* TRUE: a waiting step can fail (approval, event or sleep timeout, a rejected cost)
    Retries,        \* how many times an operator asks for a retry or a replay
    Reconcile,      \* TRUE: the stalled-run pass reconciles a running run whose steps are all final
    Undoes,         \* TRUE: a run that ended without completing can have an undo
    ExpireRuns,     \* TRUE: the timer times out a running or paused run
    Holds,          \* TRUE: a limit of the run can hold a ready first step back
    Conditions,     \* TRUE: a step's condition can be false, which skips it
    Gates,          \* TRUE: a job step can wait for the approval of its cost
    Carries,        \* TRUE: the run is a retry that takes over steps that completed
    OperatorMoves,  \* TRUE: an operator can skip or complete a step that has not ended
    Repairs,        \* how many times the reaper repairs a step that lost its wait
    CancelsJobs,    \* TRUE: somebody can cancel the job run of a step by itself
    Unstartable,    \* the steps that their definition or their data keeps from starting
    \* The rules. Each Broken configuration turns one off.
    FailsPausedRuns, \* a step that fails while the run is paused fails the run
    CancelsSteps,    \* ending a run cancels the steps still open
    RetryIsNewRun,   \* a retry makes a new linked run and leaves this one final
    CancelKeepsUndo, \* a cancel of a run whose undo runs changes nothing
    UndoIsOpen,      \* retention and the project delete keep a run whose undo runs
    KindFence,       \* the loops that queue job runs leave a pipeline run alone
    WaitsForDeps,    \* a step starts only once each of its dependencies counts
    StartsHeld,      \* a step a limit held back starts like any other
    SkipCounts,      \* a skipped step counts for its dependents
    SkipsAllDependents, \* skip_dependents skips every step after the failed one, not only the next
    SkipLeavesRunning, \* skip_dependents leaves a step that runs
    ChecksAtStart,   \* a run with no open step left at its start is checked at once
    GateReleases,    \* an approved cost lets the step start
    RepairKeepsStatus, \* the reaper repairs a waiting step without moving its status
    StartFails,      \* a step that cannot start fails, and the transaction that readied it stays
    CancelIsFailure, \* a canceled step takes the failure policy of a failed one
    FailCancelsJobs, \* a step failure that fails the run cancels the job runs of the steps still open
    \* Outputs in object storage (PIPE-051).
    Large,          \* the steps whose output is over the inline limit; {} leaves object storage out
    AChild,         \* TRUE: step a is a child pipeline run, and its output comes from that run
    Emits,          \* TRUE: a step that completes sends its output as an event (event_emit_key)
    Takes,          \* the kinds of row that take the value in the transaction that writes its key
    DeleteReleases  \* the delete of a run lets go of the values of its steps and of its undo

VARIABLES
    run,       \* runs.state
    undo,      \* runs.undo_state, "none" for NULL
    sr,        \* sr[s]: pipeline_step_runs.status of step s
    begun,     \* begun[s]: pipeline_step_runs.started_at is set
    approved,  \* the steps whose cost an approval let through (approvals.StepApproved)
    due,       \* a completion check is owed to the run (the callback that moved a step calls it)
    kept,      \* FALSE: retention deleted the run
    paused,    \* pauses used so far
    retried,   \* retries used so far
    repaired,  \* repairs of the reaper so far
    jobs,      \* the job steps whose job run is queued or running
    val        \* the large outputs and who refers to them, see "Large outputs"

vars == <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

Steps == {"a", "b", "c"}
Kind(s) == IF s = "a" THEN AKind ELSE "job"
PolicyOf(s) == IF s = "a" THEN Policy ELSE "fail_pipeline"
\* depends_on of each step.
Deps(s) == CASE s = "b" -> {"a"} [] s = "c" -> {"b"} [] OTHER -> {}

\* The job steps with a cost limit (cost_gate_threshold_microusd).
Gated(s) == Gates /\ Kind(s) = "job"
\* The sets of steps a retry may take over, before the rule of Carriable. A recording names the
\* one set its retry took over.
CarryCandidates == SUBSET Steps

\* descendants: the steps that depend on s, directly or through others. It depends on the constants
\* alone, so the checker computes it once.
DescOf ==
    LET R[n \in 0..Cardinality(Steps)] ==
            [s \in Steps |-> IF n = 0 THEN {t \in Steps : s \in Deps(t)}
                             ELSE R[n - 1][s] \cup {t \in Steps : Deps(t) \cap R[n - 1][s] # {}}]
    IN R[Cardinality(Steps)]
Desc(s) == DescOf[s]
Dependents(s) == IF SkipsAllDependents THEN Desc(s) ELSE {t \in Steps : s \in Deps(t)}

AllFinal == \A s \in Steps : sr[s] \in FinalSRStates
Open == run \in {"running", "paused"}

\* endedBadly: how a step ends that did not do its work. In a run that goes on, a step is canceled
\* only with its own job run.
BadEnds == {"failed"} \cup (IF CancelIsFailure THEN {"canceled"} ELSE {})

\* countedBy: a step counts for its dependents when it completed or was skipped, or failed or was
\* canceled under continue.
Counts(d) ==
    \/ sr[d] = "completed"
    \/ SkipCounts /\ sr[d] = "skipped"
    \/ sr[d] \in BadEnds /\ PolicyOf(d) = "continue"
DepsMet(s) == \A d \in Deps(s) : Counts(d)

\* A step that has not started and may: every dependency counts (deps_completed = deps_required).
Ready(s) == sr[s] \in {"pending", "waiting"} /\ ~begun[s] /\ (WaitsForDeps => DepsMet(s))
\* StartStepRuns and startStep take pending and waiting steps; a broken one only pending ones.
Startable(s) == Ready(s) /\ (StartsHeld \/ sr[s] = "pending" \/ Deps(s) # {})

\* CancelJobRunsByPipelineRun: the job run of a step that was canceled ends canceled with it.
JobsKept(new) == {s \in jobs : new[s] # "canceled"}

\* CancelNonTerminalStepRuns: every step not final becomes canceled.
CancelOpen(f) == [s \in Steps |-> IF f[s] \in OpenSRStates /\ CancelsSteps THEN "canceled" ELSE f[s]]

\* hasBlockingFailedStep: a failed or canceled step whose policy is not continue. A run where a step
\* failed under skip_dependents goes on with the other branches and ends failed.
Blocking == \E s \in Steps : sr[s] \in BadEnds /\ PolicyOf(s) # "continue"

\* The steps a retry may take over: each one completed in the run it retries, so each dependency of
\* it completed there too or failed under continue (retryRun, internal/pipelines/engine_retry.go).
Carriable ==
    IF Carries THEN {C \in CarryCandidates : \A s \in C : \A d \in Deps(s) : d \in C \/ PolicyOf(d) = "continue"}
               ELSE {{}}

\* createPipelineRun and retryStepRuns: the run is inserted running with its steps in one
\* transaction. A step taken over is completed; another is pending when every dependency is taken
\* over, and waiting when it still waits for one. startFirstSteps checks a run with no open step.
Init ==
    /\ run = "running" /\ undo = "none"
    /\ \E C \in Carriable :
         sr = [s \in Steps |-> IF s \in C THEN "completed"
                               ELSE IF Deps(s) \subseteq C THEN "pending" ELSE "waiting"]
    /\ begun = [s \in Steps |-> FALSE] /\ approved = {}
    /\ due = (ChecksAtStart /\ \A s \in Steps : sr[s] \in FinalSRStates)
    /\ kept = TRUE /\ paused = 0 /\ retried = 0 /\ repaired = 0 /\ jobs = {}
    /\ val = [made |-> {}, gone |-> {}, ptr |-> {}, own |-> {}, srcGone |-> {}, emitGone |-> {},
              retryGone |-> FALSE, planned |-> FALSE]

-----------------------------------------------------------------------------
\* Large outputs (PIPE-051). A value is named by the step that made it. A row that holds its key is <<kind, s, v>>:
\*   "src"    what gave step s its output: its job run, the event of a wait, or the child pipeline run
\*   "step"   the step run of s
\*   "pay"    the job run or child run of s, whose payload holds the output of the step before it
\*   "emit"   the event that step s sent
\*   "undo"   the undo step of s (compensation_runs)
\*   "retry"  the step run of s in the linked run of a retry or replay
\* ptr are the rows that hold a key, own the rows of big_value_refs. A value that no row owns is deleted by a sweep. The
\* upload, the grace of a value that nobody took yet and the race of a take and a sweep are in specs/bigvalue.
Keep(old, rows) == [old EXCEPT !.ptr = @ \cup rows, !.own = @ \cup {x \in rows : x[1] \in Takes}]
Make(v, rows) == [Keep(val, rows) EXCEPT !.made = @ \cup {v}]
Drop(old, rows) == [old EXCEPT !.ptr = @ \ rows, !.own = @ \ rows]
RowsOf(kinds) == {x \in val.ptr \cup val.own : x[1] \in kinds}

\* What a step that completes with a large output writes. The output of a wait or a job may be the value of its source,
\* or a new one: an output transform and the collected outputs of a child run are uploaded again.
Finished(s) ==
    IF s \notin Large THEN {val}
    ELSE {Make(s, {<<"step", s, s>>} \cup src \cup (IF Emits THEN {<<"emit", s, s>>} ELSE {})) :
            src \in {{}, {<<"src", s, s>>}}}
\* The steps before s whose large output is in the payload of s.
Inputs(s) == {d \in Deps(s) \cap Large : sr[d] = "completed"}

\* startStep, for a step that is ready in a run that is running: a job step becomes running once
\* its job run is enqueued, a wait step becomes waiting with a start time.
Begin(s) ==
    /\ run = "running" /\ Startable(s) /\ s \notin Unstartable
    /\ sr' = [sr EXCEPT ![s] = IF Kind(s) = "job" THEN "running" ELSE "waiting"]
    /\ begun' = [begun EXCEPT ![s] = TRUE]
    /\ jobs' = IF Kind(s) = "job" THEN jobs \cup {s} ELSE jobs
    /\ UNCHANGED <<run, undo, approved, due, kept, paused, retried, repaired>>
    /\ val' = IF Kind(s) = "job" THEN Keep(val, {<<"pay", s, d>> : d \in Inputs(s)}) ELSE val

\* holdAtCostGate: a job step whose job costs more than its limit asks for an approval and waits.
Gate(s) ==
    /\ Gated(s) /\ s \notin approved
    /\ run = "running" /\ Startable(s)
    /\ sr' = [sr EXCEPT ![s] = "waiting"] /\ begun' = [begun EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<run, undo, approved, due, kept, paused, retried, repaired, jobs, val>>

\* resolveApprovals and ReleaseApprovedStepRuns: an approved cost clears the start time, and the
\* step waits for its start as a step a limit holds back does. The run starts it when it may.
Release(s) ==
    /\ Gated(s) /\ sr[s] = "waiting" /\ begun[s] /\ s \notin approved
    /\ approved' = approved \cup {s}
    /\ begun' = IF GateReleases THEN [begun EXCEPT ![s] = FALSE] ELSE begun
    /\ UNCHANGED <<run, undo, sr, due, kept, paused, retried, repaired, jobs, val>>

\* startReady with holdAsWaiting (startFirstSteps): a first step that max_parallel_steps, its
\* resource class or its concurrency key holds back goes from pending to waiting. A later step is
\* stored waiting, so its hold writes nothing.
Hold(s) ==
    /\ Holds /\ run = "running" /\ sr[s] = "pending" /\ Ready(s)
    /\ sr' = [sr EXCEPT ![s] = "waiting"]
    /\ UNCHANGED <<run, undo, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* startReady: the condition of a ready step is false, so the step is skipped, and finishSteps
\* counts it and checks the run.
Skip(s) ==
    /\ Conditions /\ run = "running" /\ Ready(s)
    /\ sr' = [sr EXCEPT ![s] = "skipped"] /\ due' = TRUE
    /\ UNCHANGED <<run, undo, begun, approved, kept, paused, retried, repaired, jobs, val>>

\* SkipStep and ForceCompleteStep (internal/pipelines/callback_progression.go): an operator ends a
\* pending or waiting step, whatever its dependencies, in a run that is running or paused, and the
\* step is counted and the run checked.
Operate(s) ==
    /\ OperatorMoves /\ Open /\ sr[s] \in {"pending", "waiting"}
    /\ \E to \in {"skipped", "completed"} :
         /\ sr' = [sr EXCEPT ![s] = to]
         \* The operator can give the output, which the request uploaded.
         /\ val' = IF to = "completed" /\ s \in Large THEN Make(s, {<<"step", s, s>>}) ELSE val
    /\ due' = TRUE
    /\ UNCHANGED <<run, undo, begun, approved, kept, paused, retried, repaired, jobs>>

\* OnJobRunTerminal, an event received, a sleep over, an approval granted: the step completes and
\* its progression owes the run a completion check.
StepOk(s) ==
    /\ IF Kind(s) = "job" THEN sr[s] = "running" ELSE sr[s] = "waiting" /\ begun[s]
    /\ sr' = [sr EXCEPT ![s] = "completed"]
    /\ due' = TRUE /\ jobs' = jobs \ {s}
    /\ UNCHANGED <<run, undo, begun, approved, kept, paused, retried, repaired>>
    /\ val' \in Finished(s)

\* applyFailurePolicy: a step ends failed or canceled, and its on_failure policy says what follows.
FailEnd(s, end) ==
    LET failed == [sr EXCEPT ![s] = end] IN
    \/ /\ PolicyOf(s) = "fail_pipeline"
       \* failPipelineAndCancel moves a running or paused run to failed, cancels the open steps,
       \* and does not call checkPipelineCompletion.
       /\ run' = IF run = "running" \/ (FailsPausedRuns /\ run = "paused") THEN "failed" ELSE run
       /\ sr' = CancelOpen(failed)
       \* The job runs of the steps canceled with it end canceled (cancelRemainingSteps).
       /\ jobs' = IF FailCancelsJobs THEN {t \in jobs \ {s} : sr'[t] # "canceled"} ELSE jobs \ {s}
       /\ UNCHANGED due
    \/ /\ PolicyOf(s) = "skip_dependents"
       \* skipDependentSteps and SkipStepRunsByRefs: the steps after it that have not ended and do
       \* not run. One runs when an operator completed a step between it and the failed one.
       /\ sr' = [t \in Steps |-> IF t \in Dependents(s)
                                    /\ failed[t] \in IF SkipLeavesRunning THEN {"pending", "waiting"}
                                                                         ELSE OpenSRStates
                                 THEN "skipped" ELSE failed[t]]
       /\ due' = TRUE /\ jobs' = jobs \ {s} /\ UNCHANGED run
    \/ /\ PolicyOf(s) = "continue"
       /\ sr' = failed /\ due' = TRUE /\ jobs' = jobs \ {s} /\ UNCHANGED run

\* The job run of a running step ends failed, timed out, expired or in the dead letter.
JobFails(s) ==
    /\ Kind(s) = "job" /\ sr[s] = "running"
    /\ FailEnd(s, "failed")
    /\ UNCHANGED <<undo, begun, approved, kept, paused, retried, repaired, val>>

\* failUnstarted: an event key that renders empty, a child pipeline that is disabled or nested too deep, a
\* condition that has no answer. The step never starts, and fails as any other step does. A pending one
\* is held first (Hold), since the table has no move from pending to failed. Without the rule the
\* transaction rolls back each time, and the step stays as it was.
StartFailed(s) ==
    /\ StartFails /\ s \in Unstartable /\ run = "running" /\ Startable(s) /\ sr[s] = "waiting"
    /\ FailEnd(s, "failed")
    /\ UNCHANGED <<undo, begun, approved, kept, paused, retried, repaired, val>>

\* CancelJobRuns, or the cancel route of a run: the job run of a running step is canceled by itself.
JobCanceled(s) ==
    /\ CancelsJobs /\ Kind(s) = "job" /\ sr[s] = "running"
    /\ IF CancelIsFailure
          THEN FailEnd(s, "canceled")
          ELSE sr' = [sr EXCEPT ![s] = "canceled"] /\ due' = TRUE /\ jobs' = jobs \ {s} /\ UNCHANGED run
    /\ UNCHANGED <<undo, begun, approved, kept, paused, retried, repaired, val>>

\* The timer driver's approval and event timeouts (TimerDriver.apply), a rejected approval or cost,
\* and the canceled event trigger fail the step run of a step that waits with a start time.
WaitFails(s) ==
    /\ WaitTimeouts /\ sr[s] = "waiting" /\ begun[s]
    /\ FailEnd(s, "failed")
    /\ UNCHANGED <<undo, begun, approved, kept, paused, retried, repaired, val>>

\* repairWaitingStepsWithoutWait (internal/scheduler/reaper.go) and ReopenWaitingStepRun(s): a step
\* that waits with neither an approval nor an event trigger loses its start time, and
\* ReconcilePipelineRun starts it again, which writes its wait again.
Repair(s) ==
    /\ repaired < Repairs /\ run = "running" /\ sr[s] = "waiting" /\ begun[s]
    /\ repaired' = repaired + 1
    /\ begun' = [begun EXCEPT ![s] = FALSE]
    /\ sr' = IF RepairKeepsStatus THEN sr ELSE [sr EXCEPT ![s] = "pending"]
    /\ UNCHANGED <<run, undo, approved, due, kept, paused, retried, jobs, val>>

\* checkPipelineCompletion: no open step left, so the run completes, or fails when a failed step
\* blocks. A run that is over is left alone.
Check ==
    /\ due /\ due' = FALSE
    /\ IF Open /\ AllFinal
          THEN run' = IF Blocking THEN "failed" ELSE "completed"
          ELSE UNCHANGED run
    /\ UNCHANGED <<undo, sr, begun, approved, kept, paused, retried, repaired, jobs, val>>

\* ReconcilePipelineRun, from the reaper's stalled-run pass: a running run is closed when every
\* step is final.
Reconcile_ ==
    /\ Reconcile /\ run = "running" /\ AllFinal
    /\ run' = IF Blocking THEN "failed" ELSE "completed"
    /\ UNCHANGED <<undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* The pause and resume routes.
Pause ==
    /\ paused < Pauses /\ run = "running"
    /\ run' = "paused" /\ paused' = paused + 1
    /\ UNCHANGED <<undo, sr, begun, approved, due, kept, retried, repaired, jobs, val>>

\* ResumePipelineRun: paused -> running, then the runnable steps start. It does not check completion.
Resume ==
    /\ run = "paused" /\ run' = "running"
    /\ UNCHANGED <<undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* The cancel route: a run that is open, and the steps still open. A run that is over is final,
\* also while its undo runs.
Cancel ==
    /\ Open \/ (~CancelKeepsUndo /\ undo = "running")
    /\ run' = "canceled" /\ sr' = CancelOpen(sr)
    /\ undo' = IF undo = "running" THEN "failed" ELSE undo
    /\ jobs' = JobsKept(CancelOpen(sr))
    /\ UNCHANGED <<begun, approved, due, kept, paused, retried, repaired, val>>

\* TimerDriver.timeOutPipeline: a pipeline_timeout timer ends running and paused runs.
Expire ==
    /\ ExpireRuns /\ Open
    /\ run' = "timed_out" /\ sr' = CancelOpen(sr)
    /\ jobs' = JobsKept(CancelOpen(sr))
    /\ UNCHANGED <<undo, begun, approved, due, kept, paused, retried, repaired, val>>

\* The compensation route, or a cancel, starts the undo beside the final state. It fails at once
\* when it cannot start.
BeginUndo ==
    /\ Undoes /\ kept /\ run \in UndoneStates /\ undo = "none"
    /\ undo' \in {"running", "failed"}
    /\ UNCHANGED <<run, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* The callback of the undo jobs.
EndUndo ==
    /\ kept /\ undo = "running"
    /\ undo' \in {"done", "failed"}
    /\ UNCHANGED <<run, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* The retry and replay routes. The new linked run is a row of its own, which starts as Init with
\* Carries.
Retry(s) ==
    /\ retried < Retries /\ kept /\ sr[s] \in FinalSRStates
    /\ run \in {"failed", "timed_out"}
    /\ retried' = retried + 1
    /\ IF RetryIsNewRun THEN UNCHANGED <<run, sr>>
                        ELSE run' = "running" /\ sr' = [sr EXCEPT ![s] = "pending"]
    /\ UNCHANGED <<undo, begun, approved, due, kept, paused, repaired, jobs>>
    /\ val' = Keep(val, {<<"retry", x[2], x[3]>> : x \in {y \in RowsOf({"step"}) : sr[y[2]] = "completed"}})

\* Retention and the delete of a project take a run that is over.
Delete ==
    /\ kept /\ run \in FinalPipelineStates /\ (UndoIsOpen => undo # "running")
    \* NOT EXISTS in DeleteRetainedPipelineRuns: the job runs and child runs below the run go first.
    /\ Large # {} => \A s \in Steps : begun[s] /\ Kind(s) = "job" => s \in val.srcGone
    /\ kept' = FALSE
    /\ val' = IF DeleteReleases THEN Drop(val, RowsOf({"step", "undo"}))
                                ELSE [val EXCEPT !.ptr = @ \ RowsOf({"step", "undo"})]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, paused, retried, repaired, jobs>>

\* A loop for job runs (a retry that is due, a reschedule, the promoter) that forgets the kind
\* queues the run, and an engine would call it.
JobLoop ==
    /\ ~KindFence /\ run = "running" /\ run' = "queued"
    /\ UNCHANGED <<undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs, val>>

\* planUndo and CreateUndoSteps: the undo of a step gets the output the step or its late job run left.
PlanUndo ==
    /\ Large # {} /\ kept /\ undo = "running" /\ ~val.planned
    /\ val' = [Keep(val, {<<"undo", x[2], x[3]>> : x \in {y \in RowsOf({"step", "src"}) : y[2] = y[3]}})
                 EXCEPT !.planned = TRUE]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

\* RecordLateRunResult: the job of a step that was canceled with its run answers after all.
LateAnswer(s) ==
    /\ s \in Large \ (val.made \cup val.srcGone) /\ Kind(s) = "job" /\ begun[s] /\ sr[s] = "canceled"
    /\ val' = Make(s, {<<"src", s, s>>})
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

\* DeleteRetainedRuns keeps the job run of a step while its pipeline run is open or being undone. Nothing keeps a child
\* pipeline run that is over, so it can go while its parent still works. The event of a wait may go here at any time after
\* the step ended; the sweep of events keeps it longer, and not for as long as the step.
SourceGone(s) ==
    /\ Large # {} /\ begun[s] /\ s \notin val.srcGone /\ sr[s] \in FinalSRStates /\ s \notin jobs
    /\ (Kind(s) = "job" /\ ~(AChild /\ s = "a")) => run \in FinalPipelineStates /\ undo # "running"
    /\ val' = [Drop(val, {x \in RowsOf({"src", "pay"}) : x[2] = s}) EXCEPT !.srcGone = @ \cup {s}]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

\* Retention deletes the event a step sent.
EmitGone(s) ==
    /\ <<"emit", s, s>> \in val.ptr
    /\ val' = [Drop(val, {<<"emit", s, s>>}) EXCEPT !.emitGone = @ \cup {s}]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

\* The linked run of a retry is deleted, before or after the run it retried.
RetryGone ==
    /\ Large # {} /\ retried > 0 /\ ~val.retryGone
    /\ val' = [Drop(val, RowsOf({"retry"})) EXCEPT !.retryGone = TRUE]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

\* Only in a Broken configuration: a step that ended with the key of its output takes the value in a later transaction.
TakeLater(s) ==
    /\ "step" \notin Takes /\ <<"step", s, s>> \in val.ptr \ val.own /\ s \notin val.gone
    /\ val' = [val EXCEPT !.own = @ \cup {<<"step", s, s>>}]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

Free(v) == \A x \in val.own : x[3] # v
\* The sweep of big values deletes one that nobody owns.
Sweep(v) ==
    /\ v \in val.made \ val.gone /\ Free(v)
    /\ val' = [val EXCEPT !.gone = @ \cup {v}]
    /\ UNCHANGED <<run, undo, sr, begun, approved, due, kept, paused, retried, repaired, jobs>>

ValueStep ==
    \/ PlanUndo \/ RetryGone
    \/ \E s \in Steps : LateAnswer(s) \/ SourceGone(s) \/ EmitGone(s) \/ TakeLater(s) \/ Sweep(s)

Next ==
    \/ Check \/ Reconcile_ \/ Pause \/ Resume \/ Cancel \/ Expire
    \/ BeginUndo \/ EndUndo \/ Delete \/ JobLoop
    \/ \E s \in Steps :
         \/ Begin(s) \/ Gate(s) \/ Release(s) \/ Hold(s) \/ Skip(s) \/ Operate(s)
         \/ StepOk(s) \/ JobFails(s) \/ JobCanceled(s) \/ StartFailed(s) \/ WaitFails(s) \/ Repair(s) \/ Retry(s)
    \/ ValueStep

Fairness ==
    /\ WF_vars(Check) /\ WF_vars(Reconcile_) /\ WF_vars(Resume) /\ WF_vars(EndUndo)
    /\ \A s \in Steps : WF_vars(Begin(s)) /\ WF_vars(StepOk(s)) /\ WF_vars(JobFails(s))
                        /\ WF_vars(StartFailed(s))
                        /\ WF_vars(Release(s)) /\ WF_vars(Sweep(s))
    \* A pending step that cannot start is held and fails in one transaction.
    /\ \A s \in Unstartable : WF_vars(Hold(s))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
TypeOK ==
    /\ IsRunState(run) /\ undo \in UndoStates
    /\ sr \in [Steps -> SRStates] /\ begun \in [Steps -> BOOLEAN] /\ approved \subseteq Steps
    /\ due \in BOOLEAN /\ kept \in BOOLEAN /\ paused \in 0..Pauses /\ retried \in 0..Retries
    /\ repaired \in 0..Repairs /\ jobs \subseteq Steps
    /\ val.made \subseteq Large /\ val.gone \subseteq val.made
    /\ \A x \in val.ptr \cup val.own : x \in {"src", "step", "pay", "emit", "undo", "retry"} \X Steps \X val.made

\* Every write of the run, of a step run and of the undo is an edge of its table.
RunMovesLegal == [][PipelineStep(run, run')]_vars
StepMovesLegal == [][\A s \in Steps : SRStep(sr[s], sr'[s])]_vars
UndoMovesLegal == [][UndoStep(undo, undo')]_vars

\* A pipeline run is never in a state the queue, a retry or a wake looks for.
NeverInQueue == run \in PipelineStates

\* run_rules_hold: only a run that ended without completing has an undo.
UndoAfterEnd == undo # "none" => run \in UndoneStates

\* A run that is over stays as it ended, whatever happens to its undo.
FinalStays == [][(run \in FinalPipelineStates) => (run' = run)]_vars

\* Nothing deletes a run whose undo still needs it.
UndoKeepsRun == undo = "running" => kept

\* A run that is over leaves no job run of its steps queued or running.
NoLiveJobInEndedRun == run \in FinalPipelineStates => jobs = {}

\* A run that is over holds no open step.
NoOpenStepInEndedRun == run \in FinalPipelineStates => AllFinal

\* A run that is paused has a step to resume, or a completion check owed that ends it.
PausedRunHasWork == run = "paused" => (~AllFinal \/ due)

\* A step starts only once each step it depends on ended in a way that lets it go on: completed,
\* skipped, or failed or canceled under continue.
Starts(s) == begun'[s] /\ ~begun[s]
StartsAfterDeps ==
    [][\A s \in Steps : Starts(s) => \A d \in Deps(s) :
         sr[d] \in {"completed", "skipped"} \/ (sr[d] \in {"failed", "canceled"} /\ PolicyOf(d) = "continue")]_vars

\* A run completes only when no step failed or was canceled against its policy.
CompletedDidItsWork ==
    run = "completed" => \A s \in Steps : sr[s] \in {"failed", "canceled"} => PolicyOf(s) = "continue"

\* No step after a step that failed or was canceled under skip_dependents starts.
NothingAfterSkippedFailure ==
    [][\A f \in Steps : sr[f] \in {"failed", "canceled"} /\ PolicyOf(f) = "skip_dependents" =>
         \A s \in Desc(f) : ~Starts(s)]_vars

\* A running run ends, under fair steps, fair completion checks and the stalled-run pass, and so
\* does an undo.
PipelineEnds == (run = "running") ~> (run \in FinalPipelineStates)
\* PIPE-051. A row that holds the key of a value finds it: no step, payload, undo, retry or event points to one that is gone.
KeyHasItsValue == \A x \in val.ptr : x[3] \notin val.gone

\* A step that completed with a large output still has it while its run is there, so the next step gets it.
OutputIsKept == kept => \A s \in Large : sr[s] = "completed" => <<"step", s, s>> \in val.ptr /\ s \notin val.gone

\* Only rows that exist own a value, so nothing is kept for a row that is gone.
RowThere(x) ==
    CASE x[1] \in {"src", "pay"} -> x[2] \notin val.srcGone
      [] x[1] \in {"step", "undo"} -> kept
      [] x[1] = "emit" -> x[2] \notin val.emitGone
      [] OTHER -> ~val.retryGone
OwnersExist == \A x \in val.own : RowThere(x)

\* A value that nobody owns goes.
FreeValuesGo == \A v \in Steps : (v \in val.made /\ Free(v)) ~> (v \in val.gone)

UndoEnds == (undo = "running") ~> (undo \in {"done", "failed"})

=============================================================================
