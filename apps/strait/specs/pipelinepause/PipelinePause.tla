---------------------------- MODULE PipelinePause ----------------------------
\* A pause of a pipeline run against the job run of one of its steps. Four writers can make that run
\* ready or start it meanwhile: the claim, the wake of a delayed run, the release of a budget hold
\* and the resume.
EXTENDS RunFSM

CONSTANTS
  PauseTakesQueued,   \* the pause also moves a run that is still queued
  PauseTakesClaim,    \* the pause moves a run that a claim took after the pause first read it
  ReleaseAsksRun,     \* a wake and a budget release read the pipeline run first
  ReleaseLocksRun,    \* and hold its row until they commit
  ResumeKeepsHold     \* the resume leaves a run with an open budget hold paused

VARIABLES
  pipe,      \* the pipeline run: "running" or "paused"
  pausing,   \* the pause has the row of the pipeline run and has not committed
  saw,       \* the state of the job run when the pause first read it
  st,        \* the job run of the step
  hold,      \* a budget holds it: "none" or "open"
  rel,       \* a wake or a budget release under way: "idle", "go" or "stay"
  overruled  \* the resume queued a run that a budget still held

vars == <<pipe, pausing, saw, st, hold, rel, overruled>>

Init ==
  /\ pipe = "running" /\ pausing = FALSE /\ saw = "none"
  /\ st = "queued" /\ hold = "none" /\ rel = "idle" /\ overruled = FALSE

\* handlePausePipelineRun, in the transaction of the request: the update of the pipeline run takes
\* its row, and MarkJobRunsPausedByPipelineRun reads the runs of its steps.
PauseStart ==
  /\ pipe = "running" /\ ~pausing
  /\ ReleaseLocksRun => rel = "idle"
  /\ pausing' = TRUE /\ saw' = st
  /\ UNCHANGED <<pipe, st, hold, rel, overruled>>

\* The lock on the job run is taken and its state read again, then the transaction commits.
Taken == {"running"} \cup (IF PauseTakesQueued THEN {"queued"} ELSE {})
PauseCommit ==
  /\ pausing /\ pausing' = FALSE /\ pipe' = "paused" /\ saw' = "none"
  /\ st' = IF st \in Taken /\ saw \in Taken /\ (PauseTakesClaim \/ st = saw) THEN "paused" ELSE st
  /\ UNCHANGED <<hold, rel, overruled>>

\* ResumePipelineRun and RequeuePausedRuns, one transaction with the same row.
Resume ==
  /\ pipe = "paused" /\ (ReleaseLocksRun => rel = "idle")
  /\ pipe' = "running"
  /\ IF st = "paused" /\ (ResumeKeepsHold => hold = "none")
       THEN st' = "queued" /\ overruled' = (hold = "open")
       ELSE UNCHANGED <<st, overruled>>
  /\ UNCHANGED <<pausing, saw, hold, rel>>

\* pgQueClaimSQL. It reads no pipeline run.
Claim ==
  /\ st = "queued" /\ st' = "running"
  /\ UNCHANGED <<pipe, pausing, saw, hold, rel, overruled>>

\* The claimed run cannot be called yet, so it waits with a wake time, or a retry queues it.
PutBack ==
  /\ st = "running" /\ st' \in {"waiting", "queued"}
  /\ UNCHANGED <<pipe, pausing, saw, hold, rel, overruled>>

\* usage.Budgets.Admit: a budget holds the claimed run.
BudgetHolds ==
  /\ st = "running" /\ st' = "paused" /\ hold' = "open"
  /\ UNCHANGED <<pipe, pausing, saw, rel, overruled>>

Finish ==
  /\ st = "running" /\ st' = "completed"
  /\ UNCHANGED <<pipe, pausing, saw, hold, rel, overruled>>

\* WakeSnoozedRuns, ActivateScheduledRuns, Budgets.Approve and Budgets.ReleaseHeld: what they decide
\* about the pipeline run, and later their write.
Releasable == st = "waiting" \/ (st = "paused" /\ hold = "open")
ReleaseStart ==
  /\ rel = "idle" /\ Releasable
  /\ ReleaseLocksRun => ~pausing
  /\ rel' = IF ReleaseAsksRun /\ pipe = "paused" THEN "stay" ELSE "go"
  /\ UNCHANGED <<pipe, pausing, saw, st, hold, overruled>>

\* An approval closes the hold of a run whose pipeline run is paused, and leaves the run to the
\* resume. A sweep that found room changes nothing there.
ReleaseCommit ==
  /\ rel # "idle" /\ rel' = "idle"
  /\ IF Releasable /\ rel = "go"
       THEN st' = "queued" /\ hold' = "none"
       ELSE st' = st /\ hold' \in {hold, "none"}
  /\ UNCHANGED <<pipe, pausing, saw, overruled>>

Next ==
  \/ PauseStart \/ PauseCommit \/ Resume \/ Claim \/ PutBack \/ BudgetHolds \/ Finish
  \/ ReleaseStart \/ ReleaseCommit

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ pipe \in {"running", "paused"} /\ pausing \in BOOLEAN
  /\ saw \in RunStates \cup {"none"} /\ st \in RunStates
  /\ hold \in {"none", "open"} /\ rel \in {"idle", "go", "stay"} /\ overruled \in BOOLEAN

\* While the pipeline run is paused, no step runs and none can be claimed.
NothingStartsPaused == pipe = "paused" => st \notin {"queued", "running"}

\* A resume is not an approval.
HoldIsKept == ~overruled

\* In a run that goes on, a paused step has a budget hold that will end: nothing else would queue it.
NothingIsLeftBehind == (pipe = "running" /\ st = "paused") => hold = "open"

RunMovesLegal == [][RunStep(st, st')]_vars
=============================================================================
