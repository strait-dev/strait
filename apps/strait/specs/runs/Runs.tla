-------------------------------- MODULE Runs --------------------------------
(***************************************************************************)
(* One job run, the processes that write its state, and the SQL guards     *)
(* those writes pass through. README.md maps every action to the code.     *)
(*                                                                         *)
(* The run is one row of runs, and a move is one statement that changes it *)
(* only if its WHERE clause still holds. ready_generation is not a counter *)
(* here: owner is the executor whose claim has the current generation, and *)
(* 0 once the generation has moved on without a claim. kept holds earlier  *)
(* claims that still match the generation, which only a mutation produces. *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    MaxAttempts,    \* jobs.max_attempts
    MaxClaims,      \* claims ever made; claim i is held by executor i
    MaxFaults,      \* executors that go silent or die
    MaxReplays,     \* dead-letter replays
    Mode,           \* "http" or "worker" (jobs.execution_mode)
    Starts,         \* states a run is created in
    Features,       \* subset of {"cancel", "sdk", "ttl", "pause", "wait", "deadline"}
    Guards,         \* the code has all of AllGuards; a Broken config drops one
    Observe         \* TRUE records the history that some properties read

AllGuards == {"state", "claim", "silence", "attemptHeartbeat", "reapOrphan",
              "release", "sdkClaim"}

VARIABLES
    st,         \* runs.state
    att,        \* runs.attempt
    reason,     \* runs.failure_reason
    owner,      \* holder of the claim of the current runs.ready_generation, or 0
    kept,       \* earlier holders whose generation was never raised
    retry,      \* runs.next_retry_at: "none", "waiting" or "due"
    hb,         \* run_attempts.heartbeat_at of the open attempt: "fresh" or "old"
    ttl,        \* runs.expires_at has passed
    ex,         \* executors
    task,       \* open worker_tasks row (worker mode)
    reaper,     \* Reaper.reapStale between its read and its writes
    expirer,    \* Reaper.reapExpired between its read and its write
    canceler,   \* handleCancelRun between its read and its write
    claims, faults, replays, pauses,
    finalWrites, acks, staleWrite, lostAttempt, reapedHealthy, reapedHeard,
    sinceReplay, badReplay      \* history, read only by properties

sched == <<claims, faults, replays, pauses>>
history == <<finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
             reapedHeard, sinceReplay, badReplay>>
run == <<st, att, reason, owner, kept, retry>>
vars == <<run, hb, ttl, ex, task, reaper, expirer, canceler, sched, history>>

Executors == 1..MaxClaims
Open == {"scheduled", "queued", "running", "waiting", "paused"}
Final == {"completed", "failed", "timed_out", "expired", "canceled", "dead_letter"}
Reasons == {"none", "job_error", "crash"}

\* internal/domain/run_state.go, runMoves: the 22 moves.
Moves ==
    {<<"scheduled", t>> : t \in {"queued", "canceled", "expired"}} \cup
    {<<"queued", t>> : t \in {"running", "canceled", "expired", "timed_out"}} \cup
    {<<"running", t>> : t \in {"waiting", "paused", "completed", "failed",
                               "timed_out", "canceled", "dead_letter", "queued"}} \cup
    {<<"waiting", t>> : t \in {"running", "queued", "timed_out", "canceled"}} \cup
    {<<"paused", t>> : t \in {"queued", "canceled", "timed_out"}}

NoTask == [ex |-> 0, att |-> 0]
Idle   == [pc |-> "idle", att |-> 0, ex |-> 0, heard |-> FALSE]
Free   == [pc |-> "free", att |-> 0, health |-> "ok", faulted |-> FALSE]
Done   == [pc |-> "done", att |-> 0, health |-> "ok", faulted |-> FALSE]

Ended == st \in Final

-----------------------------------------------------------------------------
\* The WHERE clauses of internal/store/run_moves.go, moveRun.

\* r.state = from
From(from) == "state" \in Guards => st = from

\* The writer's claim has the current generation.
Current(e) == owner = e \/ e \in kept

\* r.ready_generation = the generation of the claim the writer holds
Holds(e) == "claim" \in Guards => Current(e)

\* An executor's write: from running, with its claim.
ExecutorWhere(e) == From("running") /\ Holds(e)

\* The reaper's write: its claim fence, and no heartbeat since its scan.
ReaperWhere ==
    /\ From("running")
    /\ Holds(reaper.ex)
    /\ "silence" \in Guards => ~reaper.heard

CountFinal ==
    finalWrites' = IF finalWrites < 2 THEN finalWrites + 1 ELSE finalWrites

\* A move into a final state. The generation stays.
WriteFinal(to, why) ==
    /\ st' = to /\ reason' = why /\ retry' = "none"
    /\ CountFinal
    /\ UNCHANGED <<att, owner, kept>>

\* A move into queued: the generation rises, so nobody owns the run.
WriteQueued(a, timer) ==
    /\ st' = "queued" /\ att' = a /\ reason' = "none" /\ owner' = 0 /\ kept' = {}
    /\ retry' = timer

KeepRun == UNCHANGED <<run, finalWrites>>

-----------------------------------------------------------------------------
Init ==
    /\ st \in Starts
    /\ att = 1 /\ reason = "none" /\ owner = 0 /\ kept = {} /\ retry = "none"
    /\ hb = "old" /\ ttl = FALSE
    /\ ex = [e \in Executors |-> Free]
    /\ task = NoTask
    /\ reaper = Idle /\ expirer = "idle" /\ canceler = "idle"
    /\ claims = 0 /\ faults = 0 /\ replays = 0 /\ pauses = 0
    /\ finalWrites = 0 /\ acks = 0 /\ staleWrite = FALSE /\ lostAttempt = FALSE
    /\ reapedHealthy = FALSE /\ reapedHeard = FALSE
    /\ sinceReplay = FALSE /\ badReplay = FALSE

(***************************************************************************)
(* Queue side                                                              *)
(***************************************************************************)
\* ActivateScheduledRuns: scheduled -> queued and its ready event, one
\* transaction.
PromoteDue ==
    /\ st = "scheduled"
    /\ WriteQueued(att, "none")
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, history>>

RetryComesDue ==
    /\ retry = "waiting"
    /\ retry' = "due"
    /\ UNCHANGED <<st, att, reason, owner, kept, hb, ttl, ex, task, reaper,
                   expirer, canceler, sched, history>>

\* ReleaseDueRetries: clears the timer and sends the ready event.
PromoteRetry ==
    /\ st = "queued" /\ retry = "due"
    /\ retry' = "none"
    /\ UNCHANGED <<st, att, reason, owner, kept, hb, ttl, ex, task, reaper,
                   expirer, canceler, sched, history>>

\* pgQueClaimSQL: queued -> running, opening the attempt with its own heartbeat.
Claim ==
    /\ claims < MaxClaims /\ st = "queued" /\ retry # "waiting"
    /\ LET e == claims + 1 IN
         /\ st' = "running" /\ owner' = e /\ retry' = "none"
         /\ ex' = [ex EXCEPT ![e] =
                     [pc |-> IF Mode = "http" THEN "calling" ELSE "claimed",
                      att |-> att, health |-> "ok", faulted |-> FALSE]]
         /\ claims' = e
    /\ hb' = IF "attemptHeartbeat" \in Guards \/ claims = 0 THEN "fresh" ELSE hb
    /\ badReplay' = (badReplay \/ (sinceReplay /\ att # 1))
    /\ sinceReplay' = FALSE
    /\ UNCHANGED <<att, reason, kept, ttl, task, reaper, expirer, canceler,
                   faults, replays, pauses, finalWrites, acks, staleWrite,
                   lostAttempt, reapedHealthy, reapedHeard>>

(***************************************************************************)
(* Executors, heartbeats and faults                                        *)
(***************************************************************************)
Registered(e) == ex[e].pc \in {"claimed", "calling"}  \* HeartbeatManager

\* WorkerDispatcher.WorkerDispatch -> CreateWorkerTask (worker mode only).
AssignTask(e) ==
    /\ ex[e].pc = "claimed" /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].pc = "calling"]
    /\ task' = IF owner = e THEN [ex |-> e, att |-> ex[e].att] ELSE task
    /\ UNCHANGED <<run, hb, ttl, reaper, expirer, canceler, sched, history>>

\* HeartbeatManager.flush -> runHeartbeatSQL: the open attempt of its claim.
Flush(e) ==
    /\ Registered(e) /\ ex[e].health = "ok" /\ owner = e
    /\ st \in {"running", "paused"}
    /\ hb' = "fresh"
    /\ reaper' = IF reaper.pc # "idle" /\ reaper.ex = e
                 THEN [reaper EXCEPT !.heard = TRUE] ELSE reaper
    /\ UNCHANGED <<run, ttl, ex, task, expirer, canceler, sched, history>>

\* STALE_THRESHOLD passes with no heartbeat for the open attempt.
Age ==
    /\ st = "running" /\ hb = "fresh"
    /\ ~(owner # 0 /\ Registered(owner) /\ ex[owner].health = "ok")
    /\ hb' = "old"
    /\ UNCHANGED <<run, ttl, ex, task, reaper, expirer, canceler, sched, history>>

Busy(e) == ex[e].pc \in {"claimed", "calling"}

\* A GC pause, a partition from PostgreSQL, or failing heartbeat flushes.
Silence(e) ==
    /\ faults < MaxFaults /\ Busy(e) /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].health = "silent", ![e].faulted = TRUE]
    /\ faults' = faults + 1
    /\ UNCHANGED <<run, hb, ttl, task, reaper, expirer, canceler, claims,
                   replays, pauses, history>>

Recover(e) ==
    /\ ex[e].health = "silent"
    /\ ex' = [ex EXCEPT ![e].health = "ok"]
    /\ UNCHANGED <<run, hb, ttl, task, reaper, expirer, canceler, sched, history>>

\* The engine process holding the claim dies.
Die(e) ==
    /\ faults < MaxFaults /\ Busy(e) /\ ex[e].health # "dead"
    /\ ex' = [ex EXCEPT ![e].health = "dead", ![e].faulted = TRUE]
    /\ faults' = faults + 1
    /\ UNCHANGED <<run, hb, ttl, task, reaper, expirer, canceler, claims,
                   replays, pauses, history>>

CloseTask(e) == task' = IF task.ex = e THEN NoTask ELSE task

\* An executor's final UpdateRunStatus(running, to). A repeat of its own move
\* answers nil, so the caller enqueues webhooks and triggers.
ExecutorFinal(e, to, why) ==
    LET applied == ExecutorWhere(e)
        ok == applied \/ (st = to /\ Holds(e))
    IN /\ IF applied THEN WriteFinal(to, why) ELSE KeepRun
       /\ acks' = IF Observe /\ ok /\ acks < 2 THEN acks + 1 ELSE acks
       /\ staleWrite' = (staleWrite \/ (Observe /\ applied /\ owner # e))
       /\ ex' = [ex EXCEPT ![e] = Done]
       /\ CloseTask(e)
       /\ UNCHANGED <<hb, ttl, reaper, expirer, canceler, sched, lostAttempt,
                      reapedHealthy, reapedHeard, sinceReplay, badReplay>>

\* handleSuccessWithStats -> completeRunWithWebhook.
Succeed(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok"
    /\ ExecutorFinal(e, "completed", "none")

\* handleFailure / handleTimeout with no attempt left.
FailLast(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok" /\ ex[e].att >= MaxAttempts
    /\ ExecutorFinal(e, "dead_letter", "job_error")

\* requeueRunForRetry: one UpdateRunStatus(running, queued) that also sets
\* next_retry_at.
FailRetry(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok" /\ ex[e].att < MaxAttempts
    /\ IF ExecutorWhere(e)
       THEN /\ WriteQueued(ex[e].att + 1, "waiting")
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
            /\ lostAttempt' = (lostAttempt \/
                  (Observe /\ st = "running" /\ ex[e].att + 1 <= att))
            /\ UNCHANGED finalWrites
       ELSE KeepRun /\ UNCHANGED <<staleWrite, lostAttempt>>
    /\ ex' = [ex EXCEPT ![e] = Done]
    /\ CloseTask(e)
    /\ UNCHANGED <<hb, ttl, reaper, expirer, canceler, sched, acks,
                   reapedHealthy, reapedHeard, sinceReplay, badReplay>>

ExecutorStep(e) == Succeed(e) \/ FailLast(e) \/ FailRetry(e)

(***************************************************************************)
(* SDK calls, from customer code. UpdateRunStatusForActiveRun and moveRun  *)
(* fence on the attempt and on the claim generation in the run token.      *)
(***************************************************************************)
SdkWhere(e) ==
    /\ From("running")
    /\ att = ex[e].att
    /\ "sdkClaim" \in Guards => Current(e)

SdkFinal(e, to, why) ==
    /\ "sdk" \in Features
    /\ ex[e].pc = "calling"
    /\ SdkWhere(e)                           \* otherwise 409
    /\ WriteFinal(to, why)
    /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, acks,
                   lostAttempt, reapedHealthy, reapedHeard, sinceReplay,
                   badReplay>>

SdkComplete(e) == SdkFinal(e, "completed", "none")
SdkFail(e) == SdkFinal(e, "failed", "job_error")

\* handleSDKWaitForEvent and spawn with await_completion: running -> waiting,
\* which releases the claim.
SdkWait(e) ==
    /\ "wait" \in Features /\ pauses = 0
    /\ ex[e].pc = "calling"
    /\ SdkWhere(e)
    /\ st' = "waiting" /\ owner' = 0 /\ kept' = {} /\ pauses' = 1
    /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
    /\ UNCHANGED <<att, reason, retry, hb, ttl, ex, task, reaper, expirer,
                   canceler, claims, faults, replays, finalWrites, acks,
                   lostAttempt, reapedHealthy, reapedHeard, sinceReplay,
                   badReplay>>

\* The event arrives: waiting -> queued, a new generation and the same attempt.
Wake ==
    /\ st = "waiting"
    /\ WriteQueued(att, "none")
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, history>>

(***************************************************************************)
(* Reaper: lost heartbeats                                                 *)
(***************************************************************************)
OpenTask == task.ex # 0 /\ task.att = att

\* ListStaleRuns: an old heartbeat on the open attempt, and in worker mode no
\* open task for it.
ReaperList ==
    /\ reaper.pc = "idle"
    /\ Mode = "http" \/ ("reapOrphan" \in Guards /\ ~OpenTask)
    /\ st = "running" /\ hb = "old"
    /\ reaper' = [pc |-> "listed", att |-> att, ex |-> owner, heard |-> FALSE]
    /\ reapedHealthy' = (reapedHealthy \/
          (Observe /\ owner # 0 /\ Registered(owner) /\ ~ex[owner].faulted))
    /\ UNCHANGED <<run, hb, ttl, ex, task, expirer, canceler, sched,
                   finalWrites, acks, staleWrite, lostAttempt, reapedHeard,
                   sinceReplay, badReplay>>

\* retryStaleRun: attempts left? A read of the job, no write.
ReaperDecide ==
    /\ reaper.pc = "listed"
    /\ reaper' = [reaper EXCEPT
                    !.pc = IF reaper.att < MaxAttempts THEN "requeue" ELSE "crash"]
    /\ UNCHANGED <<run, hb, ttl, ex, task, expirer, canceler, sched, history>>

\* retryStaleRun: UpdateRunStatus(running, queued) with its retry time. A
\* refused write leaves the run alone.
ReaperRequeue ==
    /\ reaper.pc = "requeue"
    /\ IF ReaperWhere
       THEN /\ WriteQueued(reaper.att + 1, "waiting")
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # reaper.ex))
            /\ reapedHeard' = (reapedHeard \/ (Observe /\ reaper.heard))
            /\ lostAttempt' = (lostAttempt \/
                  (Observe /\ st = "running" /\ reaper.att + 1 <= att))
            /\ UNCHANGED finalWrites
       ELSE KeepRun /\ UNCHANGED <<staleWrite, reapedHeard, lostAttempt>>
    /\ reaper' = Idle
    /\ UNCHANGED <<hb, ttl, ex, task, expirer, canceler, sched, acks,
                   reapedHealthy, sinceReplay, badReplay>>

\* crashStaleRun: UpdateRunStatus(running, dead_letter, crash).
ReaperCrash ==
    /\ reaper.pc = "crash"
    /\ IF ReaperWhere
       THEN /\ WriteFinal("dead_letter", "crash")
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # reaper.ex))
            /\ reapedHeard' = (reapedHeard \/ (Observe /\ reaper.heard))
       ELSE KeepRun /\ UNCHANGED <<staleWrite, reapedHeard>>
    /\ reaper' = Idle
    /\ UNCHANGED <<hb, ttl, ex, task, expirer, canceler, sched, acks,
                   lostAttempt, reapedHealthy, sinceReplay, badReplay>>

\* requeueLostWorkerRunsSQL: gives up the open task of a lost worker. With
\* attempts left the run is queued; on the last attempt it keeps running with no
\* task, and the reaper ends it.
SweepRecover ==
    /\ Mode = "worker" /\ task.ex # 0 /\ ex[task.ex].health = "dead"
    /\ IF st = "running" /\ att < MaxAttempts
       THEN WriteQueued(att + 1, "none")
       ELSE UNCHANGED run
    /\ task' = NoTask
    /\ UNCHANGED <<hb, ttl, ex, reaper, expirer, canceler, sched, history>>

(***************************************************************************)
(* Expiry, cancel, replay                                                  *)
(***************************************************************************)
TtlPasses ==
    /\ "ttl" \in Features /\ ~ttl
    /\ ttl' = TRUE
    /\ UNCHANGED <<run, hb, ex, task, reaper, expirer, canceler, sched, history>>

\* ListExpiredRuns, then UpdateRunStatus(read state, expired).
ExpireList ==
    /\ expirer = "idle" /\ ttl /\ st \in {"scheduled", "queued"}
    /\ expirer' = st
    /\ UNCHANGED <<run, hb, ttl, ex, task, reaper, canceler, sched, history>>

ExpireWrite ==
    /\ expirer # "idle"
    /\ IF From(expirer) THEN WriteFinal("expired", "none") ELSE KeepRun
    /\ expirer' = "idle"
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, canceler, sched, acks, staleWrite,
                   lostAttempt, reapedHealthy, reapedHeard, sinceReplay,
                   badReplay>>

\* reapRunDeadlines: the run timeout ends the run from any state it has not
\* ended in, whoever holds it.
DeadlinePasses ==
    /\ "deadline" \in Features /\ st \in {"queued", "running", "waiting", "paused"}
    /\ WriteFinal("timed_out", "none")
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, acks,
                   staleWrite, lostAttempt, reapedHealthy, reapedHeard,
                   sinceReplay, badReplay>>

\* handleCancelRun: GetRun, then UpdateRunStatus(read state, canceled).
CancelRead ==
    /\ "cancel" \in Features /\ canceler = "idle" /\ ~Ended
    /\ canceler' = st
    /\ UNCHANGED <<run, hb, ttl, ex, task, reaper, expirer, sched, history>>

CancelWrite ==
    /\ canceler \in Open
    /\ IF From(canceler) THEN WriteFinal("canceled", "none") ELSE KeepRun
    /\ canceler' = "done"
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, sched, acks, staleWrite,
                   lostAttempt, reapedHealthy, reapedHeard, sinceReplay,
                   badReplay>>

\* ReplayDeadLetterRun -> reopenDeadLetterRun: attempt 1, no retry time.
Replay ==
    /\ replays < MaxReplays /\ st = "dead_letter"
    /\ WriteQueued(1, "none")
    /\ replays' = replays + 1
    /\ finalWrites' = 0 /\ acks' = 0 /\ sinceReplay' = Observe
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, claims, faults,
                   pauses, staleWrite, lostAttempt, reapedHealthy, reapedHeard,
                   badReplay>>

(***************************************************************************)
(* Pause and resume                                                        *)
(***************************************************************************)
\* handlePauseRun and MarkJobRunsPausedByWorkflowRun: running -> paused, which
\* releases the claim. The open attempt stays.
Pause ==
    /\ "pause" \in Features /\ pauses = 0 /\ st = "running"
    /\ st' = "paused" /\ pauses' = 1
    /\ IF "release" \in Guards THEN owner' = 0 /\ kept' = {}
                               ELSE UNCHANGED <<owner, kept>>
    /\ UNCHANGED <<att, reason, retry, hb, ttl, ex, task, reaper, expirer,
                   canceler, claims, faults, replays, history>>

\* handleResumeRun and RequeuePausedRuns: paused -> queued, a new generation and
\* the same attempt. Without "release" neither move raises the generation, so
\* the paused holder still matches it.
Resume ==
    /\ "pause" \in Features /\ st = "paused"
    /\ st' = "queued" /\ reason' = "none" /\ owner' = 0 /\ retry' = "none"
    /\ kept' = IF "release" \in Guards \/ owner = 0 THEN {} ELSE kept \cup {owner}
    /\ UNCHANGED <<att, hb, ttl, ex, task, reaper, expirer, canceler, sched,
                   history>>

-----------------------------------------------------------------------------
Next ==
    \/ PromoteDue \/ RetryComesDue \/ PromoteRetry \/ Claim
    \/ Age \/ ReaperList \/ ReaperDecide \/ ReaperRequeue \/ ReaperCrash
    \/ SweepRecover
    \/ TtlPasses \/ ExpireList \/ ExpireWrite \/ CancelRead \/ CancelWrite
    \/ Replay \/ Pause \/ Resume \/ Wake \/ DeadlinePasses
    \/ \E e \in Executors :
         \/ AssignTask(e) \/ Flush(e) \/ Silence(e) \/ Recover(e) \/ Die(e)
         \/ ExecutorStep(e) \/ SdkComplete(e) \/ SdkFail(e) \/ SdkWait(e)

\* The loops run forever, and a healthy executor's call returns or times out.
Fairness ==
    /\ WF_vars(Age) /\ WF_vars(ReaperList) /\ WF_vars(ReaperDecide)
    /\ WF_vars(ReaperRequeue) /\ WF_vars(ReaperCrash) /\ WF_vars(SweepRecover)
    /\ \A e \in Executors : WF_vars(ExecutorStep(e)) /\ WF_vars(AssignTask(e))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ st \in Open \cup Final
    /\ att \in 1..MaxAttempts
    /\ reason \in Reasons
    /\ owner \in 0..MaxClaims
    /\ kept \subseteq Executors
    /\ retry \in {"none", "waiting", "due"}
    /\ hb \in {"fresh", "old"}
    /\ \A e \in Executors :
         /\ ex[e].pc \in {"free", "claimed", "calling", "done"}
         /\ ex[e].health \in {"ok", "silent", "dead"}
    /\ task.ex \in 0..MaxClaims /\ task.att \in 0..MaxAttempts
    /\ reaper.pc \in {"idle", "listed", "requeue", "crash"}

\* The CHECK constraint: only failed and dead_letter carry a reason.
ReasonOnlyOnFailure == (reason # "none") <=> (st \in {"failed", "dead_letter"})

OneFinalWrite == finalWrites <= 1

FinalNeverLeft ==
    [][Ended => \/ st' = st
                \/ st = "dead_letter" /\ replays' = replays + 1]_vars

OnlyAllowedMoves ==
    [][\/ st' = st
       \/ <<st, st'>> \in Moves
       \/ replays' = replays + 1 /\ st = "dead_letter" /\ st' = "queued"]_vars

\* A dead executor's claim does not stay: the run is requeued or ends. A run an
\* operator holds paused is allowed to stay held.
DeadExecutorRecovered ==
    \A e \in Executors :
        (owner = e /\ st = "running" /\ ex[e].health = "dead")
            ~> (owner # e \/ st # "running")

\* The properties that read history fail when Observe is off, so that they can
\* never pass without having looked.
OneFinalAck == Observe /\ acks <= 1
OnlyClaimHolderWrites == Observe /\ ~staleWrite
RetryAdvancesAttempt == Observe /\ ~lostAttempt
AttemptNeverGoesBack == [][att' >= att \/ replays' # replays]_vars
ReplayStartsAtOne == Observe /\ ~badReplay
\* The model has only retryable failures, so dead_letter means attempts spent.
DeadLetterOnlyWhenSpent == st = "dead_letter" => att >= MaxAttempts
ReaperSparesHealthyExecutor == Observe /\ ~reapedHealthy
ReaperSparesHeardExecutor == Observe /\ ~reapedHeard

=============================================================================
