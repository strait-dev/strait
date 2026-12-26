----------------------------- MODULE BatchFlush -----------------------------
(* The buffered batches of one job: the flusher that starts a run for each one,
   beside the API that admits other runs of the project and a user who pauses
   and resumes the job. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Batches,      \* the batches that are due
    Others,       \* how many runs the API is asked for
    Limit,        \* how many runs of the project may be queued
    MaxPauses,    \* how often the job is paused
    MaxAborts,    \* how many flushes fail or die before their commit
    ReadsJob,     \* the flush reads the job again in its transaction
    ChecksLimit,  \* the flush counts the queued runs
    TakesLock,    \* the flush counts under the project's admission lock
    KeepsRefused  \* a refused flush leaves the items in the buffer

NoBatch == "none"

VARIABLES
    buffer,       \* batches whose items are buffered
    runs,         \* runs started for each batch
    queued,       \* queued runs of the project
    paused,       \* the job is paused
    pauses,       \* pauses so far
    lock,         \* holder of the admission lock: "none", "flush" or "api"
    flush,        \* where the flusher is, with which batch
    latePause,    \* the job has been paused since before the open flush began
    api,          \* where the API is
    asked,        \* runs the API was asked for
    aborts,       \* failed flushes so far
    ranPaused     \* a flush that began after the pause started a run

vars == <<buffer, runs, queued, paused, pauses, lock, flush, latePause, api, asked,
          aborts, ranPaused>>

Idle == [at |-> "idle", batch |-> NoBatch]

Init ==
    /\ buffer = Batches
    /\ runs = [b \in Batches |-> 0]
    /\ queued = 0
    /\ paused = FALSE
    /\ pauses = 0
    /\ lock = "none"
    /\ flush = Idle
    /\ latePause = FALSE
    /\ api = "idle"
    /\ asked = 0
    /\ aborts = 0
    /\ ranPaused = FALSE

Pause ==
    /\ ~paused
    /\ pauses < MaxPauses
    /\ paused' = TRUE
    /\ pauses' = pauses + 1
    /\ UNCHANGED <<buffer, runs, queued, lock, flush, latePause, api, asked, aborts, ranPaused>>

Resume ==
    /\ paused
    /\ paused' = FALSE
    /\ latePause' = FALSE
    /\ UNCHANGED <<buffer, runs, queued, pauses, lock, flush, api, asked, aborts, ranPaused>>

\* store.ListFlushableBatches
List(b) ==
    /\ flush.at = "idle"
    /\ b \in buffer
    /\ ReadsJob => ~paused
    /\ flush' = [at |-> "listed", batch |-> b]
    /\ UNCHANGED <<buffer, runs, queued, paused, pauses, lock, latePause, api, asked, aborts, ranPaused>>

\* inFireTx: the transaction begins with the admission lock.
Begin ==
    /\ flush.at = "listed"
    /\ TakesLock => lock = "none"
    /\ lock' = IF TakesLock THEN "flush" ELSE lock
    /\ flush' = [flush EXCEPT !.at = "check"]
    /\ latePause' = paused
    /\ UNCHANGED <<buffer, runs, queued, paused, pauses, api, asked, aborts, ranPaused>>

Unlock == lock' = IF lock = "flush" THEN "none" ELSE lock

\* runs.CheckJob and checkFireLimits
Check ==
    /\ flush.at = "check"
    /\ IF (ReadsJob /\ paused) \/ (ChecksLimit /\ queued >= Limit)
       THEN /\ flush' = Idle
            /\ buffer' = IF KeepsRefused THEN buffer ELSE buffer \ {flush.batch}
            /\ Unlock
       ELSE /\ flush' = [flush EXCEPT !.at = "write"]
            /\ UNCHANGED <<buffer, lock>>
    /\ UNCHANGED <<runs, queued, paused, pauses, latePause, api, asked, aborts, ranPaused>>

\* The drain of the items and their run commit together.
Write ==
    /\ flush.at = "write"
    /\ buffer' = buffer \ {flush.batch}
    /\ runs' = [runs EXCEPT ![flush.batch] = @ + 1]
    /\ queued' = queued + 1
    /\ ranPaused' = (ranPaused \/ latePause)
    /\ flush' = Idle
    /\ Unlock
    /\ UNCHANGED <<paused, pauses, latePause, api, asked, aborts>>

\* A flush that fails, or whose process dies, rolls back.
Abort ==
    /\ flush.at \in {"check", "write"}
    /\ aborts < MaxAborts
    /\ aborts' = aborts + 1
    /\ flush' = Idle
    /\ Unlock
    /\ UNCHANGED <<buffer, runs, queued, paused, pauses, latePause, api, asked, ranPaused>>

\* The API admits a run of another job of the project: lock, count, insert.
ApiBegin ==
    /\ api = "idle"
    /\ asked < Others
    /\ lock = "none"
    /\ lock' = "api"
    /\ asked' = asked + 1
    /\ api' = "check"
    /\ UNCHANGED <<buffer, runs, queued, paused, pauses, flush, latePause, aborts, ranPaused>>

ApiCheck ==
    /\ api = "check"
    /\ IF queued >= Limit
       THEN /\ api' = "idle"
            /\ lock' = "none"
       ELSE /\ api' = "write"
            /\ UNCHANGED lock
    /\ UNCHANGED <<buffer, runs, queued, paused, pauses, flush, latePause, asked, aborts, ranPaused>>

ApiWrite ==
    /\ api = "write"
    /\ queued' = queued + 1
    /\ api' = "idle"
    /\ lock' = "none"
    /\ UNCHANGED <<buffer, runs, paused, pauses, flush, latePause, asked, aborts, ranPaused>>

\* A queued run is claimed, which makes room.
Claim ==
    /\ queued > 0
    /\ queued' = queued - 1
    /\ UNCHANGED <<buffer, runs, paused, pauses, lock, flush, latePause, api, asked, aborts, ranPaused>>

Flusher == (\E b \in Batches : List(b)) \/ Begin \/ Check \/ Write

Api == ApiBegin \/ ApiCheck \/ ApiWrite

Next == Pause \/ Resume \/ Flusher \/ Abort \/ Api \/ Claim

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Resume)
    /\ WF_vars(Claim)
    /\ WF_vars(ApiCheck \/ ApiWrite)
    /\ SF_vars(\E b \in Batches : List(b))
    /\ SF_vars(Begin)
    /\ WF_vars(Check \/ Write)

TypeOK ==
    /\ buffer \subseteq Batches
    /\ queued \in 0..(Cardinality(Batches) + Others)
    /\ lock \in {"none", "flush", "api"}
    /\ flush.at \in {"idle", "listed", "check", "write"}
    /\ api \in {"idle", "check", "write"}

\* A batch is buffered or has its one run, never both and never neither.
BufferedOrRun == \A b \in Batches : runs[b] = IF b \in buffer THEN 0 ELSE 1

LimitHeld == queued <= Limit

\* A flush that began after the pause committed starts no run until the resume.
NoRunAfterPause == ~ranPaused

\* Batches held by a pause or a limit go on once the job runs again and there is room.
EveryBatchRuns == <>(buffer = {})

=============================================================================
