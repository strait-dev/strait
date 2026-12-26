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
EXTENDS Integers, FiniteSets, RunFSM, FailureReason

CONSTANTS
    MaxAttempts,    \* jobs.max_attempts
    MaxClaims,      \* claims ever made; claim i is held by executor i
    MaxFaults,      \* executors that go silent or die
    MaxReplays,     \* replays of a finished run
    MaxSnoozes,     \* snoozes of one run (executor_snooze.go)
    Mode,           \* "http" or "worker" (jobs.execution_mode)
    Starts,         \* states a run is created in
    Features,       \* subset of {"cancel", "sdk", "ttl", "pause", "wait", "deadline",
                    \*            "snooze", "dep", "nonretry", "cap", "bulk", "purge",
                    \*            "workflow"}; "workflow" makes the run one of kind workflow
    Guards,         \* the code has all of AllGuards; a Broken config drops one
    Observe         \* TRUE records the history that some properties read

AllGuards == {"state", "claim", "silence", "attemptHeartbeat", "reapOrphan",
              "release", "sdkClaim", "newRun", "waitKind", "purgeFinal"}

\* Guards of a workflow run, all in the code; a Broken config drops one. "beatWorkflow": the executor registers
\* the claim of a workflow call with the heartbeat sender. "workflowRules": reapStale reads the
\* attempts of a workflow run from the run, not from the jobs, where it finds none.
\* "sdkScope": runTokenAuth refuses the job routes of the SDK plane (/complete, /fail,
\* /wait-for-event, /spawn and the rest) on a workflow run, for the token of its call and the token of
\* a job (api.workflowRunTokenScope); the engine alone ends a call.
WorkflowFixes == {"beatWorkflow", "workflowRules", "sdkScope"}
Workflow == "workflow" \in Features

VARIABLES
    st,         \* runs.state
    att,        \* runs.attempt
    reason,     \* runs.failure_reason
    owner,      \* holder of the claim of the current runs.ready_generation, or 0
    kept,       \* earlier holders whose generation was never raised
    retry,      \* runs.next_retry_at: "none", "waiting" or "due"
    wk,         \* what a waiting run waits for: "none", "event", "dep" or "timer"
    gone,       \* the run row was deleted by retention
    hb,         \* run_attempts.heartbeat_at of the open attempt: "fresh" or "old"
    ttl,        \* runs.expires_at has passed
    ex,         \* executors
    task,       \* open worker_tasks row (worker mode)
    reaper,     \* Reaper.reapStale between its read and its writes
    expirer,    \* Reaper.reapExpired between its read and its write
    canceler,   \* handleCancelRun between its read and its write
    claims, faults, replays, pauses, snoozes,
    finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
    reapedHeard, wrongWake,     \* history, read only by properties
    sdkWorkflow \* a job route of the SDK plane moved a workflow run

sched == <<claims, faults, replays, pauses, snoozes>>
history == <<finalWrites, acks, staleWrite, lostAttempt, reapedHealthy,
             reapedHeard, wrongWake, sdkWorkflow>>
run == <<st, att, reason, owner, kept, retry, wk, gone>>
vars == <<run, hb, ttl, ex, task, reaper, expirer, canceler, sched, history>>

Executors == 1..MaxClaims
Open == OpenRunStates
Final == FinalRunStates
Reasons == {"none"} \cup FailureReasons

\* The states a run ends in when its attempts are spent or a retry cannot help:
\* dead_letter, or failed when the dead-letter queue is full (deadletter.Cap.Target,
\* reaper.go AdmitDeadLetters).
Ends == IF "cap" \in Features THEN {"dead_letter", "failed"} ELSE {"dead_letter"}

NoTask == [ex |-> 0, att |-> 0]
Idle   == [pc |-> "idle", att |-> 0, ex |-> 0, heard |-> FALSE]
Free   == [pc |-> "free", att |-> 0, health |-> "ok", faulted |-> FALSE]
Done   == [pc |-> "done", att |-> 0, health |-> "ok", faulted |-> FALSE]

Ended == st \in Final

-----------------------------------------------------------------------------
\* The WHERE clauses of internal/store/run_moves.go, moveRun.

\* r.state = from
From(from) == ~gone /\ ("state" \in Guards => st = from)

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
    /\ st' = to /\ reason' = why /\ retry' = "none" /\ wk' = "none"
    /\ CountFinal
    /\ UNCHANGED <<att, owner, kept, gone>>

\* A move into queued: the generation rises, so nobody owns the run.
WriteQueued(a, timer) ==
    /\ st' = "queued" /\ att' = a /\ reason' = "none" /\ owner' = 0 /\ kept' = {}
    /\ retry' = timer /\ wk' = "none" /\ UNCHANGED gone

KeepRun == UNCHANGED <<run, finalWrites, wrongWake, sdkWorkflow>>

-----------------------------------------------------------------------------
Init ==
    /\ st \in Starts
    /\ att = 1 /\ reason = "none" /\ owner = 0 /\ kept = {} /\ retry = "none"
    /\ wk = (IF st = "waiting" THEN "dep" ELSE "none") /\ gone = FALSE
    /\ hb = "old" /\ ttl = FALSE
    /\ ex = [e \in Executors |-> Free]
    /\ task = NoTask
    /\ reaper = Idle /\ expirer = "idle" /\ canceler = "idle"
    /\ claims = 0 /\ faults = 0 /\ replays = 0 /\ pauses = 0 /\ snoozes = 0
    /\ finalWrites = 0 /\ acks = 0 /\ staleWrite = FALSE /\ lostAttempt = FALSE
    /\ reapedHealthy = FALSE /\ reapedHeard = FALSE /\ wrongWake = FALSE
    /\ sdkWorkflow = FALSE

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
    /\ UNCHANGED <<st, att, reason, owner, kept, wk, gone, hb, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

\* ReleaseDueRetries: clears the timer and sends the ready event.
PromoteRetry ==
    /\ st = "queued" /\ retry = "due"
    /\ retry' = "none"
    /\ UNCHANGED <<st, att, reason, owner, kept, wk, gone, hb, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

\* pgQueClaimSQL: queued -> running, opening the attempt with its own heartbeat.
Claim ==
    /\ claims < MaxClaims /\ st = "queued" /\ retry # "waiting"
    /\ LET e == claims + 1 IN
         /\ st' = "running" /\ owner' = e /\ retry' = "none" /\ wk' = "none"
         /\ ex' = [ex EXCEPT ![e] =
                     [pc |-> IF Mode = "http" THEN "calling" ELSE "claimed",
                      att |-> att, health |-> "ok", faulted |-> FALSE]]
         /\ claims' = e
    /\ hb' = IF "attemptHeartbeat" \in Guards \/ claims = 0 THEN "fresh" ELSE hb
    /\ UNCHANGED <<att, reason, kept, gone, ttl, task, reaper, expirer, canceler,
                   faults, replays, pauses, snoozes, finalWrites, acks, staleWrite,
                   lostAttempt, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

(***************************************************************************)
(* Executors, heartbeats and faults                                        *)
(***************************************************************************)
Registered(e) == ex[e].pc \in {"claimed", "calling"}  \* HeartbeatManager

\* executeWorkflowCall registers the claim of a workflow call with the heartbeat sender
\* (beatWorkflow); without it the call beats only through a journal save, which it need not make.
Beats(e) == Registered(e) /\ (Workflow => "beatWorkflow" \in Guards)

\* WorkerDispatcher.WorkerDispatch -> CreateWorkerTask (worker mode only).
AssignTask(e) ==
    /\ ex[e].pc = "claimed" /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].pc = "calling"]
    /\ task' = IF owner = e THEN [ex |-> e, att |-> ex[e].att] ELSE task
    /\ UNCHANGED <<run, hb, ttl, reaper, expirer, canceler, sched, history>>

\* HeartbeatManager.flush -> runHeartbeatSQL: the open attempt of its claim.
Flush(e) ==
    /\ Beats(e) /\ ex[e].health = "ok" /\ owner = e
    /\ st \in {"running", "paused"}
    /\ hb' = "fresh"
    /\ reaper' = IF reaper.pc # "idle" /\ reaper.ex = e
                 THEN [reaper EXCEPT !.heard = TRUE] ELSE reaper
    /\ UNCHANGED <<run, ttl, ex, task, expirer, canceler, sched, history>>

\* STALE_THRESHOLD passes with no heartbeat for the open attempt.
Age ==
    /\ st = "running" /\ hb = "fresh"
    /\ ~(owner # 0 /\ Beats(owner) /\ ex[owner].health = "ok")
    /\ hb' = "old"
    /\ UNCHANGED <<run, ttl, ex, task, reaper, expirer, canceler, sched, history>>

Busy(e) == ex[e].pc \in {"claimed", "calling"}

\* A GC pause, a partition from PostgreSQL, or failing heartbeat flushes.
Silence(e) ==
    /\ faults < MaxFaults /\ Busy(e) /\ ex[e].health = "ok"
    /\ ex' = [ex EXCEPT ![e].health = "silent", ![e].faulted = TRUE]
    /\ faults' = faults + 1
    /\ UNCHANGED <<run, hb, ttl, task, reaper, expirer, canceler, claims,
                   replays, pauses, snoozes, history>>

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
                   replays, pauses, snoozes, history>>

CloseTask(e) == task' = IF task.ex = e THEN NoTask ELSE task

\* An executor's final UpdateRunStatus(running, to). A repeat of its own move
\* answers nil, so the caller enqueues webhooks and triggers.
ExecutorFinal(e, to, why) ==
    LET applied == ExecutorWhere(e)
        ok == applied \/ (~gone /\ st = to /\ Holds(e))
    IN /\ IF applied THEN WriteFinal(to, why) ELSE KeepRun
       /\ acks' = IF Observe /\ ok /\ acks < 2 THEN acks + 1 ELSE acks
       /\ staleWrite' = (staleWrite \/ (Observe /\ applied /\ owner # e))
       /\ ex' = [ex EXCEPT ![e] = Done]
       /\ CloseTask(e)
       /\ UNCHANGED <<hb, ttl, reaper, expirer, canceler, sched, lostAttempt,
                      reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

\* handleSuccessWithStats -> completeRunWithWebhook.
Succeed(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok"
    /\ ExecutorFinal(e, "completed", "none")

\* handleFailure / handleTimeout with no attempt left: deadLetterTarget gives
\* dead_letter, or failed when the dead-letter queue turns the run away.
FailLast(e) ==
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok" /\ ex[e].att >= MaxAttempts
    /\ \E to \in Ends : ExecutorFinal(e, to, "job_error")

\* refuseRun, handleSystemFailure and a failure the retry policy never retries
\* (poison pill, non-retryable error, snooze budget spent): the run ends with
\* attempts left, so dead_letter does not mean the attempts are spent.
FailNow(e) ==
    /\ "nonretry" \in Features
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok"
    /\ \E to \in Ends, why \in {"non_retryable", "system_error"} :
         ExecutorFinal(e, to, why)

\* snoozeRun / waitRun -> moveToWaiting -> SnoozeRunWithLock: running -> waiting
\* on the same attempt with a wake time. Like every executor write it passes the
\* claim in ctx; the move releases the claim.
Snooze(e) ==
    /\ "snooze" \in Features /\ snoozes < MaxSnoozes
    /\ ex[e].pc = "calling" /\ ex[e].health = "ok"
    /\ IF ExecutorWhere(e)
       THEN /\ st' = "waiting" /\ owner' = 0 /\ kept' = {}
            /\ retry' = "waiting" /\ wk' = "timer"
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
            /\ snoozes' = snoozes + 1
            /\ UNCHANGED <<att, reason, gone, finalWrites, lostAttempt, wrongWake, sdkWorkflow>>
       ELSE /\ KeepRun
            /\ UNCHANGED <<snoozes, staleWrite, lostAttempt, wrongWake, sdkWorkflow>>
    /\ ex' = [ex EXCEPT ![e] = Done]
    /\ CloseTask(e)
    /\ UNCHANGED <<hb, ttl, reaper, expirer, canceler, claims, faults, replays,
                   pauses, acks, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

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
       ELSE KeepRun /\ UNCHANGED <<staleWrite, lostAttempt, wrongWake, sdkWorkflow>>
    /\ ex' = [ex EXCEPT ![e] = Done]
    /\ CloseTask(e)
    /\ UNCHANGED <<hb, ttl, reaper, expirer, canceler, sched, acks,
                   reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

ExecutorStep(e) == Succeed(e) \/ FailLast(e) \/ FailRetry(e) \/ FailNow(e) \/ Snooze(e)

(***************************************************************************)
(* SDK calls, from customer code. UpdateRunStatusForActiveRun and moveRun  *)
(* fence on the attempt and on the claim generation in the run token.      *)
(***************************************************************************)
SdkWhere(e) ==
    /\ From("running")
    /\ Workflow => "sdkScope" \notin Guards     \* otherwise 403
    /\ att = ex[e].att
    /\ "sdkClaim" \in Guards => Current(e)

SdkFinal(e, to, why) ==
    /\ "sdk" \in Features
    /\ ex[e].pc = "calling"
    /\ SdkWhere(e)                           \* otherwise 409
    /\ WriteFinal(to, why)
    /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
    /\ sdkWorkflow' = (sdkWorkflow \/ (Observe /\ Workflow))
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, acks,
                   lostAttempt, reapedHealthy, reapedHeard, wrongWake>>

SdkComplete(e) == SdkFinal(e, "completed", "none")
SdkFail(e) == SdkFinal(e, "failed", "job_error")

\* handleSDKWaitForEvent and spawn with await_completion: running -> waiting,
\* which releases the claim.
SdkWait(e) ==
    /\ "wait" \in Features /\ pauses = 0
    /\ ex[e].pc = "calling"
    /\ SdkWhere(e)
    /\ st' = "waiting" /\ owner' = 0 /\ kept' = {} /\ pauses' = 1 /\ wk' = "event"
    /\ staleWrite' = (staleWrite \/ (Observe /\ owner # e))
    /\ sdkWorkflow' = (sdkWorkflow \/ (Observe /\ Workflow))
    /\ UNCHANGED <<att, reason, retry, gone, hb, ttl, ex, task, reaper, expirer,
                   canceler, claims, faults, replays, snoozes, finalWrites, acks,
                   lostAttempt, reapedHealthy, reapedHeard, wrongWake>>

\* The event arrives: waiting -> queued, a new generation and the same attempt.
\* A run waits for an event only if it opened an event wait: a snoozed run has a
\* timer and a run held on job dependencies has neither (store.WakeSnoozedRuns,
\* ListWaitingRunsByJobIDs).
Wake ==
    /\ st = "waiting" /\ ("waitKind" \in Guards => wk = "event")
    /\ WriteQueued(att, "none")
    /\ wrongWake' = (wrongWake \/ (Observe /\ wk # "event"))
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, finalWrites,
                   acks, staleWrite, lostAttempt, reapedHealthy, reapedHeard, sdkWorkflow>>

\* WakeSnoozedRuns: a waiting run whose wake time has come is queued, with a new
\* generation. The wake time is the only thing it looks at.
WakeSnoozed ==
    /\ st = "waiting" /\ retry = "due"
    /\ WriteQueued(att, "none")
    /\ wrongWake' = (wrongWake \/ (Observe /\ wk # "timer"))
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, finalWrites,
                   acks, staleWrite, lostAttempt, reapedHealthy, reapedHeard, sdkWorkflow>>

\* tryReleaseDependencyRuns -> UpdateRunStatus(waiting, queued) for a run that
\* never started and has no wake time, once its job dependencies are met. The
\* dependency check is folded into this step: specs/depwait models it.
DepRelease ==
    /\ "dep" \in Features
    /\ st = "waiting" /\ ("waitKind" \in Guards => wk = "dep")
    /\ WriteQueued(att, "none")
    /\ wrongWake' = (wrongWake \/ (Observe /\ wk # "dep"))
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, finalWrites,
                   acks, staleWrite, lostAttempt, reapedHealthy, reapedHeard, sdkWorkflow>>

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
                   finalWrites, acks, staleWrite, lostAttempt, reapedHeard, wrongWake, sdkWorkflow>>

\* reapStale: attempts left? A read of the jobs, no write. The definition of a workflow run is
\* no job, so staleRunJobs finds none and the run joins the exhausted ones.
ReaperDecide ==
    /\ reaper.pc = "listed"
    /\ reaper' = [reaper EXCEPT
                    !.pc = IF reaper.att < MaxAttempts
                              /\ (Workflow => "workflowRules" \in Guards)
                           THEN "requeue" ELSE "crash"]
    /\ UNCHANGED <<run, hb, ttl, ex, task, expirer, canceler, sched, history>>

\* requeueStaleMove: this run's row of MoveRuns, to queued with its retry time. A
\* refused row leaves the run alone.
ReaperRequeue ==
    /\ reaper.pc = "requeue"
    /\ IF ReaperWhere
       THEN /\ WriteQueued(reaper.att + 1, "waiting")
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # reaper.ex))
            /\ reapedHeard' = (reapedHeard \/ (Observe /\ reaper.heard))
            /\ lostAttempt' = (lostAttempt \/
                  (Observe /\ st = "running" /\ reaper.att + 1 <= att))
            /\ UNCHANGED finalWrites
       ELSE KeepRun /\ UNCHANGED <<staleWrite, reapedHeard, lostAttempt, wrongWake, sdkWorkflow>>
    /\ reaper' = Idle
    /\ UNCHANGED <<hb, ttl, ex, task, expirer, canceler, sched, acks,
                   reapedHealthy, wrongWake, sdkWorkflow>>

\* crashStaleMoves: its row of MoveRuns, to dead_letter with reason crash.
ReaperCrash ==
    /\ reaper.pc = "crash"
    /\ IF ReaperWhere
       THEN \E to \in Ends :
            /\ WriteFinal(to, "crash")
            /\ staleWrite' = (staleWrite \/ (Observe /\ owner # reaper.ex))
            /\ reapedHeard' = (reapedHeard \/ (Observe /\ reaper.heard))
       ELSE KeepRun /\ UNCHANGED <<staleWrite, reapedHeard, wrongWake, sdkWorkflow>>
    /\ reaper' = Idle
    /\ UNCHANGED <<hb, ttl, ex, task, expirer, canceler, sched, acks,
                   lostAttempt, reapedHealthy, wrongWake, sdkWorkflow>>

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
                   lostAttempt, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

\* TimerDriver.timeOutRuns: the run timeout ends the run from any state it has not
\* ended in, whoever holds it.
DeadlinePasses ==
    /\ "deadline" \in Features /\ st \in {"queued", "running", "waiting", "paused"}
    /\ WriteFinal("timed_out", "none")
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, acks,
                   staleWrite, lostAttempt, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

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
                   lostAttempt, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

\* A replay (POST /v2/runs/{run_id}/replay, ReplayDeadLetter) creates a new run,
\* which starts like any other, and does not write the original. The mutation
\* requeues a dead letter in place instead.
Replay ==
    /\ replays < MaxReplays /\ Ended /\ ~gone
    /\ replays' = replays + 1
    /\ IF "newRun" \in Guards
          THEN KeepRun /\ UNCHANGED <<finalWrites, acks, wrongWake, sdkWorkflow>>
          ELSE /\ st = "dead_letter" /\ WriteQueued(1, "none")
               /\ finalWrites' = 0 /\ acks' = 0
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, claims, faults,
                   pauses, snoozes, staleWrite, lostAttempt, reapedHealthy,
                   reapedHeard, wrongWake, sdkWorkflow>>

\* BulkCancelRuns: one statement moves every run of its batch that is not final
\* to canceled, from whatever state it reads under its own row lock, and holds
\* no claim.
BulkCancel ==
    /\ "bulk" \in Features /\ ~Ended
    /\ WriteFinal("canceled", "none")
    /\ UNCHANGED <<hb, ttl, ex, task, reaper, expirer, canceler, sched, acks,
                   staleWrite, lostAttempt, reapedHealthy, reapedHeard, wrongWake, sdkWorkflow>>

\* DeleteRetainedRuns: a run that finished before its cutoff is deleted with its
\* rows. Every later write to it finds no row.
Purge ==
    /\ "purge" \in Features /\ ("purgeFinal" \in Guards => Ended) /\ ~gone
    /\ gone' = TRUE
    /\ UNCHANGED <<st, att, reason, owner, kept, retry, wk, hb, ttl, ex, task,
                   reaper, expirer, canceler, sched, history>>

(***************************************************************************)
(* Pause and resume                                                        *)
(***************************************************************************)
\* handlePauseRun and MarkJobRunsPausedByPipelineRun: running -> paused, which
\* releases the claim. The open attempt stays. The second also takes a queued run,
\* which keeps the time of its retry.
Pause ==
    /\ "pause" \in Features /\ pauses = 0 /\ st \in {"running", "queued"}
    /\ st' = "paused" /\ pauses' = 1
    /\ IF "release" \in Guards THEN owner' = 0 /\ kept' = {}
                               ELSE UNCHANGED <<owner, kept>>
    /\ UNCHANGED <<att, reason, retry, wk, gone, hb, ttl, ex, task, reaper, expirer,
                   canceler, claims, faults, replays, snoozes, history>>

\* handleResumeRun and RequeuePausedRuns: paused -> queued, a new generation and
\* the same attempt. Without "release" neither move raises the generation, so
\* the paused holder still matches it. A retry that is not due yet keeps its time,
\* and a run that never started gets its start window again.
Resume ==
    /\ "pause" \in Features /\ st = "paused"
    /\ st' = "queued" /\ reason' = "none" /\ owner' = 0
    /\ retry' = IF retry = "waiting" THEN retry ELSE "none"
    /\ ttl' = (ttl /\ claims > 0)
    /\ wk' = "none"
    /\ kept' = IF "release" \in Guards \/ owner = 0 THEN {} ELSE kept \cup {owner}
    /\ UNCHANGED <<att, gone, hb, ex, task, reaper, expirer, canceler, sched,
                   history>>

-----------------------------------------------------------------------------
Next ==
    \/ PromoteDue \/ RetryComesDue \/ PromoteRetry \/ Claim \/ WakeSnoozed \/ DepRelease
    \/ BulkCancel \/ Purge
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

\* The loops that carry a run along and the people and events it waits for: the
\* promoter, the timers, the wake of a wait, an operator's resume.
Progress ==
    /\ WF_vars(PromoteDue) /\ WF_vars(RetryComesDue) /\ WF_vars(PromoteRetry)
    /\ WF_vars(WakeSnoozed) /\ WF_vars(DepRelease) /\ WF_vars(Wake)
    /\ WF_vars(Resume) /\ WF_vars(Claim)

Spec == Init /\ [][Next]_vars /\ Fairness

\* Spec with the loops that move a run forward, for the liveness properties.
LiveSpec == Spec /\ Progress

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ st \in Open \cup Final
    /\ att \in 1..MaxAttempts
    /\ reason \in Reasons
    /\ owner \in 0..MaxClaims
    /\ kept \subseteq Executors
    /\ retry \in {"none", "waiting", "due"}
    /\ wk \in {"none", "event", "dep", "timer"}
    /\ gone \in BOOLEAN
    /\ hb \in {"fresh", "old"}
    /\ \A e \in Executors :
         /\ ex[e].pc \in {"free", "claimed", "calling", "done"}
         /\ ex[e].health \in {"ok", "silent", "dead"}
    /\ task.ex \in 0..MaxClaims /\ task.att \in 0..MaxAttempts
    /\ reaper.pc \in {"idle", "listed", "requeue", "crash"}

\* The CHECK constraints of the runs table, from the shared FailureReason module.
ReasonRule == RunReasonOK(st, reason)

OneFinalWrite == finalWrites <= 1

FinalNeverLeft == [][Ended => st' = st]_vars

\* Every step of runs.state is an edge of internal/domain runMoves, taken from RunFSM.
RunMovesLegal == [][RunStep(st, st')]_vars
OnlyAllowedMoves == RunMovesLegal

\* A wait is ended only by what it waits for, and only a waiting run has a wait.
WaitKindMatchesState ==
    /\ (st = "waiting") <=> (wk # "none")
    /\ wk = "timer" => retry # "none"
    /\ wk \in {"event", "dep"} => retry = "none"
WakeOnlyItsWait == Observe /\ ~wrongWake

\* A deleted run was final and stays so.
GoneWasFinal == Observe /\ (gone => Ended)
GoneStays == [][gone => gone']_vars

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
\* Only the engine moves a workflow run: no job route of the SDK plane ends it or puts it to sleep.
EngineAloneMovesWorkflow == Observe /\ ~sdkWorkflow
RetryAdvancesAttempt == Observe /\ ~lostAttempt
AttemptNeverGoesBack == [][att' >= att]_vars
\* A retryable failure, or a lost heartbeat, dead-letters only when the attempts are
\* spent. A failure no retry can help ends the run at once, with its own reason.
DeadLetterOnlyWhenSpent ==
    (st = "dead_letter" /\ reason \in {"job_error", "crash"}) => att >= MaxAttempts

\* A run that is not held by an operator or by something it waits for ends.
Terminates == <>Ended
\* A timer that is set fires.
TimersFire == (retry # "none") ~> (retry = "none")
\* A queued run is claimed, or ends, or is moved on.
QueuedMovesOn == (st = "queued") ~> (st # "queued")
ReaperSparesHealthyExecutor == Observe /\ ~reapedHealthy
ReaperSparesHeardExecutor == Observe /\ ~reapedHeard

=============================================================================
