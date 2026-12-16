---------------------------- MODULE HandoffBatch ----------------------------
(***************************************************************************)
(* The handoff of finished job runs to their pipelines in one engine       *)
(* process: a bounded queue in memory, workers that each take a batch of   *)
(* runs from it and record all their steps in one transaction, a batch     *)
(* that fails handed on one run at a time, the step_advance timer that the *)
(* end of each run wrote, and kills that forget everything in memory.      *)
(*                                                                         *)
(* Each run is the job run of the first step of a pipeline of two steps.   *)
(* Recording its step's end starts the second step, which calls the        *)
(* customer: starts counts those starts. README.md names the code behind   *)
(* each action.                                                            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Runs,            \* the finished job runs
  Workers,         \* handoff workers of the process (afterRunLimit)
  BatchLimit,      \* runs a worker takes at once (handoffBatchLimit)
  QueueLimit,      \* runs the queue holds (handoffQueueLimit)
  MaxFailures,     \* transactions that roll back
  MaxCrashes,      \* kills of the process
  Backstop,        \* TRUE: the statement that ends a run writes its step_advance timer
  Guarded,         \* TRUE: a step already ended is left as it is by a later handoff
  AloneOnFailure,  \* TRUE: the runs of a batch that failed are handed on one at a time
  Bounded,         \* TRUE: a run that finds the queue full is not added to it
  EarlyTimer       \* TRUE: a timer may fire while its run is still in memory

ASSUME Workers \in Nat \ {0} /\ BatchLimit \in Nat \ {0} /\ QueueLimit \in Nat \ {0}

VARIABLES
  job,       \* runs.state of each job run: "running" or "ended"
  step,      \* pipeline_step_runs.status of its step: "open" or "done"
  starts,    \* ghost: how many times the second step was started (a customer call each)
  timers,    \* step_advance rows of the timers table
  notify,    \* runs whose end committed and that the process has not queued yet
  waiting,   \* runs that found the queue full and wait for room
  queue,     \* the queue of the process
  batches,   \* the batches the workers hold, each a set of runs
  alone,     \* runs of a failed batch, handed on one at a time
  lost,      \* ghost: the run left memory before its step was recorded (a drop or a kill)
  refused,   \* ghost: the run's own transaction failed
  viaTimer,  \* ghost: a timer, not a worker, recorded the step
  failures,
  crashes

vars == <<job, step, starts, timers, notify, waiting, queue, batches, alone, lost, refused,
          viaTimer, failures, crashes>>

Queued == {queue[i] : i \in 1..Len(queue)}
Held == UNION batches
InMemory == notify \cup waiting \cup Queued \cup Held \cup alone

TypeOK ==
  /\ job \in [Runs -> {"running", "ended"}]
  /\ step \in [Runs -> {"open", "done"}]
  /\ starts \in [Runs -> 0..2]
  /\ timers \subseteq Runs
  /\ notify \subseteq Runs /\ waiting \subseteq Runs /\ alone \subseteq Runs
  /\ queue \in Seq(Runs)
  /\ batches \subseteq ((SUBSET Runs) \ {{}})
  /\ lost \in [Runs -> BOOLEAN] /\ refused \in [Runs -> BOOLEAN] /\ viaTimer \in [Runs -> BOOLEAN]
  /\ failures \in 0..MaxFailures /\ crashes \in 0..MaxCrashes

Init ==
  /\ job = [r \in Runs |-> "running"]
  /\ step = [r \in Runs |-> "open"]
  /\ starts = [r \in Runs |-> 0]
  /\ timers = {}
  /\ notify = {} /\ waiting = {} /\ queue = <<>> /\ batches = {} /\ alone = {}
  /\ lost = [r \in Runs |-> FALSE]
  /\ refused = [r \in Runs |-> FALSE]
  /\ viaTimer = [r \in Runs |-> FALSE]
  /\ failures = 0 /\ crashes = 0

\* The transition of the steps of rs, in one transaction: each step still open
\* ends and starts the next step, and its timer goes.
Record(rs) ==
  /\ step' = [r \in Runs |-> IF r \in rs THEN "done" ELSE step[r]]
  /\ starts' = [r \in Runs |-> IF r \in rs /\ (step[r] = "open" \/ ~Guarded) /\ starts[r] < 2
                                 THEN starts[r] + 1 ELSE starts[r]]
  /\ timers' = timers \ rs

Lose(rs) == lost' = [r \in Runs |-> IF r \in rs /\ step[r] = "open" THEN TRUE ELSE lost[r]]

\* The executor, the completion batch or the API ends a job run: one statement
\* moves it and, with Backstop, writes the timer of its step.
End(r) ==
  /\ job[r] = "running"
  /\ job' = [job EXCEPT ![r] = "ended"]
  /\ timers' = IF Backstop THEN timers \cup {r} ELSE timers
  /\ notify' = notify \cup {r}
  /\ UNCHANGED <<step, starts, waiting, queue, batches, alone, lost, refused, viaTimer, failures, crashes>>

\* The run is given to the queue after its commit.
Notify(r) ==
  /\ r \in notify
  /\ notify' = notify \ {r}
  /\ IF Len(queue) < QueueLimit \/ ~Bounded
       THEN /\ queue' = Append(queue, r) /\ UNCHANGED waiting
       ELSE /\ waiting' = waiting \cup {r} /\ UNCHANGED queue
  /\ UNCHANGED <<job, step, starts, timers, batches, alone, lost, refused, viaTimer, failures, crashes>>

\* A worker took a batch, so there is room again.
Room(r) ==
  /\ r \in waiting
  /\ Len(queue) < QueueLimit
  /\ waiting' = waiting \ {r}
  /\ queue' = Append(queue, r)
  /\ UNCHANGED <<job, step, starts, timers, notify, batches, alone, lost, refused, viaTimer, failures, crashes>>

\* The wait for room ran out: the run is left to its timer.
GiveUp(r) ==
  /\ r \in waiting
  /\ waiting' = waiting \ {r}
  /\ Lose({r})
  /\ UNCHANGED <<job, step, starts, timers, notify, queue, batches, alone, refused, viaTimer, failures, crashes>>

\* A free worker takes up to BatchLimit runs from the head of the queue.
Take ==
  /\ Cardinality(batches) + (IF alone = {} THEN 0 ELSE 1) < Workers
  /\ Len(queue) > 0
  /\ LET n == IF Len(queue) < BatchLimit THEN Len(queue) ELSE BatchLimit
         b == {queue[i] : i \in 1..n}
     IN /\ b \notin batches
        /\ batches' = batches \cup {b}
        /\ queue' = SubSeq(queue, n + 1, Len(queue))
  /\ UNCHANGED <<job, step, starts, timers, notify, waiting, alone, lost, refused, viaTimer, failures, crashes>>

\* StepCallback.OnJobRunsTerminal records the steps of the batch together.
Commit(b) ==
  /\ b \in batches
  /\ batches' = batches \ {b}
  /\ Record(b)
  /\ UNCHANGED <<job, notify, waiting, queue, alone, lost, refused, viaTimer, failures, crashes>>

\* The transaction of the batch rolls back: nothing of it is recorded.
FailBatch(b) ==
  /\ b \in batches
  /\ failures < MaxFailures
  /\ failures' = failures + 1
  /\ batches' = batches \ {b}
  \* Without AloneOnFailure the batch's runs are dropped with it, and only their
  \* timers are left: that is not a drop of the queue or a kill (lost).
  /\ alone' = IF AloneOnFailure THEN alone \cup b ELSE alone
  /\ UNCHANGED <<job, step, starts, timers, notify, waiting, queue, lost, refused, viaTimer, crashes>>

\* OnJobRunTerminal records one run of the failed batch in a transaction of its own.
CommitAlone(r) ==
  /\ r \in alone
  /\ alone' = alone \ {r}
  /\ Record({r})
  /\ UNCHANGED <<job, notify, waiting, queue, batches, lost, refused, viaTimer, failures, crashes>>

\* That transaction rolls back too: scheduleStepRetry writes the step's timer.
FailAlone(r) ==
  /\ r \in alone
  /\ failures < MaxFailures
  /\ failures' = failures + 1
  /\ alone' = alone \ {r}
  /\ timers' = timers \cup {r}
  /\ refused' = [refused EXCEPT ![r] = TRUE]
  /\ UNCHANGED <<job, step, starts, notify, waiting, queue, batches, lost, viaTimer, crashes>>

\* The timer driver fires a due step_advance row: the transition again, from the
\* rows as they are. Without EarlyTimer the grace (store.StepAdvanceGrace)
\* outlasts a handoff the process still holds.
FireTimer(r) ==
  /\ r \in timers
  /\ EarlyTimer \/ r \notin InMemory
  /\ viaTimer' = IF step[r] = "open" THEN [viaTimer EXCEPT ![r] = TRUE] ELSE viaTimer
  /\ Record({r})
  /\ UNCHANGED <<job, notify, waiting, queue, batches, alone, lost, refused, failures, crashes>>

\* The process is killed: everything in memory is gone.
Crash ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ Lose(InMemory)
  /\ notify' = {} /\ waiting' = {} /\ queue' = <<>> /\ batches' = {} /\ alone' = {}
  /\ UNCHANGED <<job, step, starts, timers, refused, viaTimer, failures>>

Next ==
  \/ \E r \in Runs : End(r) \/ Notify(r) \/ Room(r) \/ GiveUp(r) \/ CommitAlone(r) \/ FailAlone(r) \/ FireTimer(r)
  \/ Take
  \/ \E b \in batches : Commit(b) \/ FailBatch(b)
  \/ Crash

Spec ==
  /\ Init /\ [][Next]_vars
  /\ \A r \in Runs : WF_vars(End(r)) /\ WF_vars(Notify(r)) /\ WF_vars(Room(r)) /\ WF_vars(CommitAlone(r))
                     /\ WF_vars(FireTimer(r))
  /\ WF_vars(Take)
  /\ \A b \in SUBSET Runs : WF_vars(Commit(b))

(***************************************************************************)
(* Promises.                                                               *)
(***************************************************************************)

\* The next step of a run starts at most once: no customer call repeats.
StartsOnce == \A r \in Runs : starts[r] <= 1

\* The queue holds at most its bound.
QueueBounded == Len(queue) <= QueueLimit

\* A run that a live process still had is handed on by a worker: only a drop, a
\* kill or the failure of its own transaction leaves it to its timer. A batch
\* that fails does not leave its other runs to the timer.
TimerOnlyForLost == \A r \in Runs : viaTimer[r] => lost[r] \/ refused[r]

\* Every run's step ends, whatever was dropped, failed or killed.
EventuallyRecorded == \A r \in Runs : (job[r] = "ended") ~> (step[r] = "done")
=============================================================================
