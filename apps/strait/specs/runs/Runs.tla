-------------------------------- MODULE Runs --------------------------------
(***************************************************************************)
(* One job run, the processes that write its state, and the SQL guards     *)
(* those writes pass through. README.md maps every action to the code.     *)
(*                                                                         *)
(* The run is stored in several tables and read through one view           *)
(* (job_run_read_state). A claim does not rewrite job_run_state.status, so *)
(* the model keeps the tables apart and derives the status users see.      *)
(* ready_generation is not a counter here: bumping it drops the claim and  *)
(* the ready event, which is all a new generation does.                    *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    MaxAttempts,    \* jobs.max_attempts
    MaxClaims,      \* claims ever made; claim i is held by executor i
    MaxFaults,      \* executors that go silent or die
    MaxReplays,     \* dead-letter replays
    Mode,           \* "http" or "worker" (jobs.execution_mode)
    Starts,         \* states a run is created in
    Features,       \* subset of {"cancel", "sdk", "ttl", "wfpause", "resume"}
    Fixes,          \* {} is the code as it is today; see README.md
    TerminalGuard,  \* TRUE is the code as it is today
    Observe         \* TRUE records the history that some properties read

VARIABLES
    st,         \* job_run_state.status
    sAtt,       \* job_run_state.attempt
    claim,      \* job_run_active_claims row of the current ready_generation
    ready,      \* latest job_run_ready_events row of the current generation
    term,       \* job_run_terminal_state row
    retry,      \* latest job_retries row
    hb,         \* latest job_run_heartbeats row, kept per run, not per attempt
    startedOld, \* the claim's started_at is older than STALE_THRESHOLD
    ttl,        \* expires_at has passed
    ex,         \* executors
    task,       \* open worker_tasks row (worker mode): executor id or 0
    reaper,     \* Reaper.reapStale between its read and its writes
    expirer,    \* Reaper.reapExpired between its read and its write
    canceler,   \* handleCancelRun between its read and its write
    claims, faults, replays, pauses,
    finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
    sinceReplay, badReplay      \* history, read only by properties

sched == <<claims, faults, replays, pauses>>
history == <<finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
             sinceReplay, badReplay>>
vars == <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl, ex, task,
          reaper, expirer, canceler, claims, faults, replays, pauses,
          finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
          sinceReplay, badReplay>>

Executors == 1..MaxClaims
Open == {"scheduled", "queued", "running", "waiting", "paused"}
Final == {"completed", "failed", "timed_out", "expired", "canceled", "dead_letter"}
Reasons == {"none", "job_error", "crash"}

\* internal/domain/run_state.go, runMoves: the 20 moves.
Moves ==
    {<<"scheduled", t>> : t \in {"queued", "canceled", "expired"}} \cup
    {<<"queued", t>> : t \in {"running", "canceled", "expired"}} \cup
    {<<"running", t>> : t \in {"waiting", "paused", "completed", "failed",
                               "timed_out", "canceled", "dead_letter", "queued"}} \cup
    {<<"waiting", t>> : t \in {"running", "queued", "timed_out", "canceled"}} \cup
    {<<"paused", t>> : t \in {"queued", "canceled"}}

NoClaim == [ex |-> 0, att |-> 0]
NoReady == [reason |-> "none", att |-> 0]
NoTerm  == [status |-> "none", att |-> 0, reason |-> "none", ex |-> 0]
NoRetry == [att |-> 0, due |-> FALSE]
Idle    == [pc |-> "idle", att |-> 0, ex |-> 0]
Free    == [pc |-> "free", att |-> 0, health |-> "ok", faulted |-> FALSE]
Done    == [pc |-> "done", att |-> 0, health |-> "ok", faulted |-> FALSE]

HasClaim == claim.ex # 0
Ended == term.status # "none"

\* migrations/000004_runs.up.sql, VIEW job_run_read_state.
ViewStatus ==
    IF Ended THEN term.status
    ELSE IF HasClaim /\ (st \in {"queued", "scheduled"}
                         \/ (st = "paused" /\ ready.reason = "paused_resume"))
         THEN "running"
    ELSE IF ready.reason \in {"delayed_due", "worker_recovered"} /\ st = "scheduled"
         THEN "queued"
    ELSE IF ready.reason = "paused_resume" /\ st = "paused" THEN "queued"
    ELSE st

\* COALESCE(c.attempt, ready.attempt, s.attempt)
CurAtt == IF HasClaim THEN claim.att
          ELSE IF ready.reason # "none" THEN ready.att ELSE sAtt
ViewAtt == IF Ended THEN term.att ELSE CurAtt

-----------------------------------------------------------------------------
\* The WHERE clauses of internal/store/runs.go.

\* appendRunTerminalStateQuery.
TerminalWhere(from, to) ==
    /\ TerminalGuard => ~Ended
    /\ \/ st = from
       \/ from = "running" /\ st \in {"queued", "scheduled"} /\ HasClaim
       \/ from = "running" /\ st = "paused" /\ HasClaim /\ ready.reason = "paused_resume"
       \/ from = "queued" /\ st = "scheduled"
             /\ ready.reason \in {"delayed_due", "worker_recovered"}
    /\ ~(to = "expired" /\ HasClaim)

\* appendRunTerminalState, to = expired: the generation bump requires s.status
\* to equal the status the caller read from the view.
ExpiryWhere(from) ==
    /\ ~Ended
    /\ ~HasClaim
    /\ \/ st = from
       \/ "expiry" \in Fixes /\ from = "queued"
             /\ \/ st = "scheduled" /\ ready.reason = "delayed_due"
                \/ st = "paused" /\ ready.reason = "paused_resume"

FinalWhere(from, to) ==
    IF to = "expired" THEN ExpiryWhere(from) ELSE TerminalWhere(from, to)

\* requeueActiveClaimRunState, then the plain UPDATE ... WHERE status = 'running'.
RequeueWhere ==
    /\ ~Ended
    /\ \/ HasClaim /\ st \in {"queued", "scheduled"}
       \/ st = "running"

\* The plain UPDATE of running -> paused and running -> waiting.
HoldWhere ==
    /\ ~Ended
    /\ \/ st = "running"
       \/ "hold" \in Fixes /\ ViewStatus = "running" /\ HasClaim

\* Under the "fence" fix a writer must still hold the claim it was given.
Fenced(e) == "fence" \in Fixes => claim.ex = e

\* Insert into job_run_terminal_state; its trigger deletes the claim rows.
WriteFinal(to, reason) ==
    /\ term' = [status |-> to, att |-> CurAtt, reason |-> reason, ex |-> claim.ex]
    /\ claim' = NoClaim
    /\ finalWrites' = IF finalWrites < 2 THEN finalWrites + 1 ELSE finalWrites
    /\ task' = 0
    /\ UNCHANGED <<st, sAtt>>
    /\ ready' = IF to = "expired" THEN NoReady ELSE ready

KeepRun == UNCHANGED <<st, sAtt, claim, ready, term, task, finalWrites>>

\* running -> queued for another attempt: status, attempt, generation + 1.
WriteRequeue(att) ==
    /\ st' = "queued"
    /\ sAtt' = att
    /\ claim' = NoClaim
    /\ ready' = NoReady
    /\ task' = 0
    /\ lostAttempt' = (lostAttempt \/ (Observe /\ HasClaim /\ att <= claim.att))
    /\ UNCHANGED <<term, finalWrites>>

-----------------------------------------------------------------------------
Init ==
    /\ st \in Starts
    /\ sAtt = 1
    /\ claim = NoClaim /\ ready = NoReady /\ term = NoTerm /\ retry = NoRetry
    /\ hb = "none" /\ startedOld = FALSE /\ ttl = FALSE
    /\ ex = [e \in Executors |-> Free]
    /\ task = 0
    /\ reaper = Idle /\ expirer = "idle" /\ canceler = "idle"
    /\ claims = 0 /\ faults = 0 /\ replays = 0 /\ pauses = 0
    /\ finalWrites = 0 /\ acks = 0 /\ staleWrite = FALSE /\ lostAttempt = FALSE
    /\ reapedHealthy = FALSE /\ sinceReplay = FALSE /\ badReplay = FALSE

(***************************************************************************)
(* Queue side                                                              *)
(***************************************************************************)
\* promoteDueRunsInTx: adds a ready event, leaves status 'scheduled'.
PromoteDue ==
    /\ ~Ended /\ st = "scheduled" /\ ready.reason # "delayed_due"
    /\ ready' = [reason |-> "delayed_due", att |-> sAtt]
    /\ UNCHANGED <<st, sAtt, claim, term, retry, hb, startedOld, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

RetryComesDue ==
    /\ retry.att # 0 /\ ~retry.due
    /\ retry' = [retry EXCEPT !.due = TRUE]
    /\ UNCHANGED <<st, sAtt, claim, ready, term, hb, startedOld, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

\* promoteReadyRetriesInTx: the ready event carries the retry row's attempt.
PromoteRetry ==
    /\ ~Ended /\ st = "queued" /\ retry.att # 0 /\ retry.due
    /\ retry' = NoRetry
    /\ ready' = IF ready.reason = "retry_ready" THEN ready
                ELSE [reason |-> "retry_ready", att |-> retry.att]
    /\ UNCHANGED <<st, sAtt, claim, term, hb, startedOld, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

\* claimRunsUnconstrained: one statement under FOR UPDATE SKIP LOCKED.
Claim ==
    /\ claims < MaxClaims /\ ~Ended /\ ~HasClaim
    /\ \/ st = "queued"
       \/ st = "scheduled" /\ ready.reason \in {"delayed_due", "worker_recovered"}
       \/ st = "paused" /\ ready.reason = "paused_resume"
    /\ ~(retry.att # 0 /\ ~retry.due)        \* strait_run_retry_blocked
    /\ LET e == claims + 1 IN
         /\ claim' = [ex |-> e, att |-> CurAtt]
         /\ ex' = [ex EXCEPT ![e] =
                     [pc |-> IF Mode = "http" THEN "calling" ELSE "claimed",
                      att |-> CurAtt, health |-> "ok", faulted |-> FALSE]]
         /\ claims' = e
    /\ startedOld' = FALSE
    /\ hb' = IF "heartbeat" \in Fixes THEN "none" ELSE hb
    /\ badReplay' = (badReplay \/ (sinceReplay /\ CurAtt # 1))
    /\ sinceReplay' = FALSE
    /\ UNCHANGED <<st, sAtt, ready, term, retry, ttl, task, reaper, expirer,
                   canceler, faults, replays, pauses, finalWrites, acks,
                   staleWrite, lostAttempt, reapedHealthy>>

(***************************************************************************)
(* Executors, heartbeats and faults                                        *)
(***************************************************************************)
Registered(e) == ex[e].pc \in {"claimed", "calling", "requeue"}  \* HeartbeatManager

\* WorkerDispatcher.WorkerDispatch -> CreateWorkerTask (worker mode only).
AssignTask(e) ==
    /\ ex[e].pc = "claimed" /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].pc = "calling"]
    /\ task' = IF claim.ex = e THEN e ELSE task
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl,
                   reaper, expirer, canceler, sched, history>>

\* HeartbeatManager.flush -> BatchUpsertHeartbeatSideTable.
Flush(e) ==
    /\ Registered(e) /\ ex[e].health = "ok" /\ hb # "fresh"
    /\ hb' = "fresh"
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, startedOld, ttl, ex,
                   task, reaper, expirer, canceler, sched, history>>

\* STALE_THRESHOLD passes with nobody heartbeating this run.
Age ==
    /\ ~\E e \in Executors : Registered(e) /\ ex[e].health = "ok"
    /\ hb = "fresh" \/ (HasClaim /\ ~startedOld)
    /\ hb' = IF hb = "fresh" THEN "old" ELSE hb
    /\ startedOld' = (HasClaim \/ startedOld)
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, ttl, ex, task, reaper,
                   expirer, canceler, sched, history>>

Busy(e) == ex[e].pc \in {"claimed", "calling", "requeue"}

\* A GC pause, a partition from PostgreSQL, or failing heartbeat flushes.
Silence(e) ==
    /\ faults < MaxFaults /\ Busy(e) /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].health = "silent", ![e].faulted = TRUE]
    /\ faults' = faults + 1
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl,
                   task, reaper, expirer, canceler, claims, replays, pauses,
                   history>>

Recover(e) ==
    /\ ex[e].health = "silent"
    /\ ex' = [ex EXCEPT ![e].health = "ok"]
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl,
                   task, reaper, expirer, canceler, sched, history>>

\* The engine process holding the claim dies.
Die(e) ==
    /\ faults < MaxFaults /\ Busy(e) /\ ex[e].health # "dead"
    /\ ex' = [ex EXCEPT ![e].health = "dead", ![e].faulted = TRUE]
    /\ faults' = faults + 1
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl,
                   task, reaper, expirer, canceler, claims, replays, pauses,
                   history>>

\* An executor's final UpdateRunStatus(running, to). A run already in `to`
\* answers nil, so the caller enqueues webhooks and triggers as the winner.
ExecutorFinal(e, to, reason) ==
    LET applied == FinalWhere("running", to) /\ Fenced(e)
        ok == applied \/ (ViewStatus = to /\ ("fence" \in Fixes => term.ex = e))
    IN /\ IF applied THEN WriteFinal(to, reason) ELSE KeepRun
       /\ acks' = IF Observe /\ ok /\ acks < 2 THEN acks + 1 ELSE acks
       /\ staleWrite' = (staleWrite \/ (Observe /\ applied /\ claim.ex # e))
       /\ ex' = [ex EXCEPT ![e] = Done]
       /\ UNCHANGED <<retry, hb, startedOld, ttl, reaper, expirer, canceler,
                      sched, lostAttempt, reapedHealthy, sinceReplay, badReplay>>

\* handleSuccessWithStats -> completeRunWithWebhook.
Succeed(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok"
    /\ ExecutorFinal(e, "completed", "none")

\* handleFailure / handleTimeout with no attempt left.
FailLast(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok" /\ ex[e].att >= MaxAttempts
    /\ ExecutorFinal(e, "dead_letter", "job_error")

\* requeueRunForRetry, first statement: ScheduleRetry. It is not conditional on
\* the status move that follows. Under "fence" both are one transaction.
FailRetry(e) ==
    /\ "fence" \notin Fixes
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok" /\ ex[e].att < MaxAttempts
    /\ retry' = [att |-> ex[e].att + 1, due |-> FALSE]
    /\ ex' = [ex EXCEPT ![e].pc = "requeue"]
    /\ UNCHANGED <<st, sAtt, claim, ready, term, hb, startedOld, ttl, task,
                   reaper, expirer, canceler, sched, history>>

\* requeueRunForRetry, second statement: UpdateRunStatus(running, queued).
RequeueRetry(e) ==
    /\ IF "fence" \in Fixes
       THEN /\ ex[e].pc = "calling" /\ ex[e].att < MaxAttempts
            /\ retry' = IF RequeueWhere /\ Fenced(e)
                        THEN [att |-> ex[e].att + 1, due |-> FALSE] ELSE retry
       ELSE ex[e].pc = "requeue" /\ UNCHANGED retry
    /\ ex[e].health = "ok"
    /\ IF RequeueWhere /\ Fenced(e)
       THEN /\ WriteRequeue(ex[e].att + 1)
            /\ staleWrite' = (staleWrite \/ (Observe /\ claim.ex # e))
       ELSE KeepRun /\ UNCHANGED <<staleWrite, lostAttempt>>
    /\ ex' = [ex EXCEPT ![e] = Done]
    /\ UNCHANGED <<hb, startedOld, ttl, reaper, expirer, canceler, sched, acks,
                   reapedHealthy, sinceReplay, badReplay>>

ExecutorStep(e) == Succeed(e) \/ FailLast(e) \/ FailRetry(e) \/ RequeueRetry(e)

(***************************************************************************)
(* SDK complete and fail, from customer code. UpdateRunStatusForActiveRun  *)
(* fences on the attempt in the run token.                                 *)
(***************************************************************************)
SdkFinal(e, to, reason) ==
    /\ "sdk" \in Features
    /\ ex[e].pc = "calling"
    /\ FinalWhere("running", to) /\ CurAtt = ex[e].att   \* otherwise 409 or no-op
    /\ WriteFinal(to, reason)
    /\ UNCHANGED <<retry, hb, startedOld, ttl, ex, reaper, expirer, canceler,
                   sched, acks, staleWrite, lostAttempt, reapedHealthy,
                   sinceReplay, badReplay>>

SdkComplete(e) == SdkFinal(e, "completed", "none")
SdkFail(e) == SdkFinal(e, "failed", "job_error")

(***************************************************************************)
(* Reaper: lost heartbeats                                                 *)
(***************************************************************************)
\* COALESCE(hb.last_hb, rs.heartbeat_at, rs.started_at) < NOW() - threshold
Stale ==
    IF "heartbeat" \in Fixes THEN hb # "fresh" /\ startedOld
    ELSE IF hb # "none" THEN hb = "old" ELSE startedOld

\* ListStaleRuns. It skips execution_mode = 'worker'.
ReaperList ==
    /\ reaper.pc = "idle"
    /\ Mode = "http" \/ ("orphan" \in Fixes /\ task = 0)
    /\ ViewStatus = "running" /\ Stale
    /\ reaper' = [pc |-> "listed", att |-> ViewAtt, ex |-> claim.ex]
    /\ reapedHealthy' = (reapedHealthy \/
          (Observe /\ HasClaim /\ Registered(claim.ex) /\ ~ex[claim.ex].faulted))
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl, ex,
                   task, expirer, canceler, sched, finalWrites, acks,
                   staleWrite, lostAttempt, sinceReplay, badReplay>>

ReaperFenced == "fence" \in Fixes => claim.ex = reaper.ex

\* retryStaleRun: attempts left? then ScheduleRetry.
ReaperDecide ==
    /\ reaper.pc = "listed"
    /\ IF reaper.att < MaxAttempts
       THEN /\ reaper' = [reaper EXCEPT !.pc = "requeue"]
            /\ retry' = IF "fence" \in Fixes THEN retry
                        ELSE [att |-> reaper.att + 1, due |-> FALSE]
       ELSE reaper' = [reaper EXCEPT !.pc = "crash"] /\ UNCHANGED retry
    /\ UNCHANGED <<st, sAtt, claim, ready, term, hb, startedOld, ttl, ex, task,
                   expirer, canceler, sched, history>>

\* retryStaleRun: UpdateRunStatus(running, queued). nil when already queued;
\* ErrRunConflict falls through to crashStaleRun.
ReaperRequeue ==
    /\ reaper.pc = "requeue"
    /\ IF RequeueWhere /\ ReaperFenced
       THEN /\ WriteRequeue(reaper.att + 1)
            /\ retry' = IF "fence" \in Fixes
                        THEN [att |-> reaper.att + 1, due |-> FALSE] ELSE retry
            /\ staleWrite' = (staleWrite \/ (Observe /\ claim.ex # reaper.ex))
            /\ reaper' = Idle
       ELSE /\ KeepRun /\ UNCHANGED <<retry, staleWrite, lostAttempt>>
            /\ reaper' = IF ViewStatus = "queued" \/ ~ReaperFenced
                         THEN Idle ELSE [reaper EXCEPT !.pc = "crash"]
    /\ UNCHANGED <<hb, startedOld, ttl, ex, expirer, canceler, sched, acks,
                   reapedHealthy, sinceReplay, badReplay>>

\* crashStaleRun: UpdateRunStatus(running, dead_letter, crash).
ReaperCrash ==
    /\ reaper.pc = "crash"
    /\ IF FinalWhere("running", "dead_letter") /\ ReaperFenced
       THEN /\ WriteFinal("dead_letter", "crash")
            /\ staleWrite' = (staleWrite \/ (Observe /\ claim.ex # reaper.ex))
       ELSE KeepRun /\ UNCHANGED staleWrite
    /\ reaper' = Idle
    /\ UNCHANGED <<retry, hb, startedOld, ttl, ex, expirer, canceler, sched,
                   acks, lostAttempt, reapedHealthy, sinceReplay, badReplay>>

\* RecoverStaleWorkerTasksExceptRefs: sees only runs with a worker_tasks row.
SweepRecover ==
    /\ Mode = "worker" /\ task # 0 /\ ex[task].health = "dead" /\ ~Ended
    /\ st = "running" \/ (st \in {"queued", "scheduled"} /\ HasClaim)
    /\ IF HasClaim
       THEN ready' = [reason |-> "worker_recovered", att |-> claim.att] /\ UNCHANGED st
       ELSE st' = "queued" /\ ready' = NoReady
    /\ claim' = NoClaim
    /\ task' = 0
    /\ UNCHANGED <<sAtt, term, retry, hb, startedOld, ttl, ex, reaper, expirer,
                   canceler, sched, history>>

(***************************************************************************)
(* Expiry, cancel, replay                                                  *)
(***************************************************************************)
TtlPasses ==
    /\ "ttl" \in Features /\ ~ttl
    /\ ttl' = TRUE
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ex, task,
                   reaper, expirer, canceler, sched, history>>

\* ListExpiredRuns, then UpdateRunStatus(read status, expired).
ExpireList ==
    /\ expirer = "idle" /\ ttl /\ ViewStatus \in {"scheduled", "queued"}
    /\ expirer' = ViewStatus
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl, ex,
                   task, reaper, canceler, sched, history>>

ExpireWrite ==
    /\ expirer # "idle"
    /\ IF ExpiryWhere(expirer) THEN WriteFinal("expired", "none") ELSE KeepRun
    /\ expirer' = "idle"
    /\ UNCHANGED <<retry, hb, startedOld, ttl, ex, reaper, canceler, sched, acks,
                   staleWrite, lostAttempt, reapedHealthy, sinceReplay, badReplay>>

\* handleCancelRun: GetRun, then UpdateRunStatus(read status, canceled).
CancelRead ==
    /\ "cancel" \in Features /\ canceler = "idle" /\ ~Ended
    /\ canceler' = ViewStatus
    /\ UNCHANGED <<st, sAtt, claim, ready, term, retry, hb, startedOld, ttl, ex,
                   task, reaper, expirer, sched, history>>

CancelWrite ==
    /\ canceler \in Open
    /\ IF TerminalWhere(canceler, "canceled")
       THEN WriteFinal("canceled", "none") ELSE KeepRun
    /\ canceler' = "done"
    /\ UNCHANGED <<retry, hb, startedOld, ttl, ex, reaper, expirer, sched, acks,
                   staleWrite, lostAttempt, reapedHealthy, sinceReplay, badReplay>>

\* ReplayDeadLetterRun -> reactivateRunTerminalState. Retry rows stay.
\* "replayClearsRetry" is the suggested ClearRetry in the same transaction.
Replay ==
    /\ replays < MaxReplays /\ term.status = "dead_letter"
    /\ term' = NoTerm /\ st' = "queued" /\ sAtt' = 1
    /\ claim' = NoClaim /\ ready' = NoReady /\ task' = 0
    /\ replays' = replays + 1
    /\ finalWrites' = 0 /\ acks' = 0 /\ sinceReplay' = Observe
    /\ retry' = IF "replayClearsRetry" \in Fixes THEN NoRetry ELSE retry
    /\ UNCHANGED <<hb, startedOld, ttl, ex, reaper, expirer, canceler,
                   claims, faults, pauses, staleWrite, lostAttempt,
                   reapedHealthy, badReplay>>

(***************************************************************************)
(* Pause and resume                                                        *)
(***************************************************************************)
\* MarkJobRunsPausedByWorkflowRun: keeps the generation, so the claim stays.
WorkflowPause ==
    /\ "wfpause" \in Features /\ pauses = 0 /\ ~Ended
    /\ st = "running" \/ (st \in {"queued", "scheduled"} /\ HasClaim)
    /\ st' = "paused"
    /\ pauses' = 1
    /\ UNCHANGED <<sAtt, claim, ready, term, retry, hb, startedOld, ttl, ex, task,
                   reaper, expirer, canceler, claims, faults, replays, history>>

\* PgQueQueue.requeuePausedJobRunsInTx: new generation and a ready event, but
\* job_run_state.status stays 'paused'.
WorkflowResume ==
    /\ "wfpause" \in Features /\ ~Ended /\ st = "paused"
    /\ ready.reason # "paused_resume"
    /\ claim' = NoClaim /\ task' = 0
    /\ IF "resumedStatus" \in Fixes
       THEN st' = "queued" /\ ready' = NoReady
       ELSE UNCHANGED st /\ ready' = [reason |-> "paused_resume", att |-> sAtt]
    /\ UNCHANGED <<sAtt, term, retry, hb, startedOld, ttl, ex, reaper, expirer,
                   canceler, sched, history>>

\* handleResumeRun: UpdateRunStatus(paused, queued). The generation stays.
RunResume ==
    /\ "resume" \in Features /\ ViewStatus = "paused" /\ st = "paused"
    /\ st' = "queued"
    /\ IF "runResume" \in Fixes
       THEN claim' = NoClaim /\ ready' = NoReady /\ task' = 0
       ELSE UNCHANGED <<claim, ready, task>>
    /\ UNCHANGED <<sAtt, term, retry, hb, startedOld, ttl, ex, reaper, expirer,
                   canceler, sched, history>>

\* handlePauseRun and handleSDKWaitForEvent share this guard. It matches no
\* claimed run today, so the step exists only under the "hold" fix.
RunPause ==
    /\ "hold" \in Fixes /\ "resume" \in Features /\ pauses = 0
    /\ ViewStatus = "running" /\ HoldWhere
    /\ st' = "paused" /\ claim' = NoClaim /\ ready' = NoReady /\ task' = 0
    /\ pauses' = 1
    /\ UNCHANGED <<sAtt, term, retry, hb, startedOld, ttl, ex, reaper, expirer,
                   canceler, claims, faults, replays, history>>

\* DeleteInactiveActiveClaims.
GcClaim ==
    /\ HasClaim /\ ~Ended
    /\ ~(st \in {"queued", "scheduled"}
         \/ (st = "paused" /\ ready.reason = "paused_resume"))
    /\ claim' = NoClaim
    /\ UNCHANGED <<st, sAtt, ready, term, retry, hb, startedOld, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

-----------------------------------------------------------------------------
Next ==
    \/ PromoteDue \/ RetryComesDue \/ PromoteRetry \/ Claim
    \/ Age \/ ReaperList \/ ReaperDecide \/ ReaperRequeue \/ ReaperCrash
    \/ SweepRecover
    \/ TtlPasses \/ ExpireList \/ ExpireWrite \/ CancelRead \/ CancelWrite
    \/ Replay \/ WorkflowPause \/ WorkflowResume \/ RunResume \/ RunPause
    \/ GcClaim
    \/ \E e \in Executors :
         \/ AssignTask(e) \/ Flush(e) \/ Silence(e) \/ Recover(e) \/ Die(e)
         \/ ExecutorStep(e) \/ SdkComplete(e) \/ SdkFail(e)

\* The loops run forever, and a healthy executor's call returns or times out.
Fairness ==
    /\ WF_vars(Age) /\ WF_vars(ReaperList) /\ WF_vars(ReaperDecide)
    /\ WF_vars(ReaperRequeue) /\ WF_vars(ReaperCrash) /\ WF_vars(SweepRecover)
    /\ \A e \in Executors : WF_vars(ExecutorStep(e)) /\ WF_vars(AssignTask(e))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ st \in Open
    /\ sAtt \in 1..MaxAttempts
    /\ claim.ex \in 0..MaxClaims /\ claim.att \in 0..MaxAttempts
    /\ ready.reason \in {"none", "delayed_due", "retry_ready", "paused_resume",
                         "worker_recovered"}
    /\ term.status \in Final \cup {"none"} /\ term.reason \in Reasons
    /\ term.att \in 0..MaxAttempts
    /\ retry.att \in 0..MaxAttempts
    /\ hb \in {"none", "fresh", "old"}
    /\ \A e \in Executors :
         /\ ex[e].pc \in {"free", "claimed", "calling", "requeue", "done"}
         /\ ex[e].health \in {"ok", "silent", "dead"}
    /\ task \in 0..MaxClaims
    /\ reaper.pc \in {"idle", "listed", "requeue", "crash"}
    /\ ViewStatus \in Open \cup Final

\* The CHECK constraint: only failed and dead_letter carry a reason.
ReasonOnlyOnFailure == (term.reason # "none") <=> (term.status \in {"failed", "dead_letter"})

OneFinalWrite == finalWrites <= 1

FinalNeverLeft ==
    [][Ended => \/ term' = term
                \/ term.status = "dead_letter" /\ replays' = replays + 1]_vars

OnlyAllowedMoves ==
    [][\/ ViewStatus' = ViewStatus
       \/ <<ViewStatus, ViewStatus'>> \in Moves
       \/ replays' = replays + 1 /\ ViewStatus = "dead_letter" /\ ViewStatus' = "queued"]_vars

\* A dead executor's claim does not stay: the run is requeued or ends. A run an
\* operator holds paused is allowed to stay held.
DeadExecutorRecovered ==
    \A e \in Executors :
        (claim.ex = e /\ ex[e].health = "dead") ~> (claim.ex # e \/ ViewStatus = "paused")

\* The properties that read history fail when Observe is off, so that they can
\* never pass without having looked.
OneFinalAck == Observe /\ acks <= 1
OnlyClaimHolderWrites == Observe /\ ~staleWrite
RetryAdvancesAttempt == Observe /\ ~lostAttempt
AttemptNeverGoesBack == [][ViewAtt' >= ViewAtt \/ replays' # replays]_vars
ReplayStartsAtOne == Observe /\ ~badReplay
\* The model has only retryable failures, so dead_letter means attempts spent.
DeadLetterOnlyWhenSpent == term.status = "dead_letter" => term.att >= MaxAttempts
ReaperSparesHealthyExecutor == Observe /\ ~reapedHealthy

\* An operation the move table allows is accepted when nothing races it.
OpenRunCanBeCanceled == ~Ended => TerminalWhere(ViewStatus, "canceled")
UnclaimedRunCanExpire ==
    (~Ended /\ ~HasClaim /\ ViewStatus \in {"scheduled", "queued"}) => ExpiryWhere(ViewStatus)
RunningRunCanBeHeld == (ViewStatus = "running" /\ HasClaim) => HoldWhere

=============================================================================
