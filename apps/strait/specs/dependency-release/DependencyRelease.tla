-------------------------- MODULE DependencyRelease --------------------------
\* Two finished dependencies release the same held run. The run can start and wait for an event
\* between the moment a release lists it and the moment it queues it.
EXTENDS RunFSM

CONSTANTS
  Releasers,
  Fenced     \* TRUE: the queue statement also requires that the run never started

VARIABLES
  run,       \* "waiting", "queued" or "running"
  started,   \* the run has started at least once
  pc,        \* per releaser: "idle", "listed" or "done"
  early      \* a release queued a run that had started

vars == <<run, started, pc, early>>

Init ==
  /\ run = "waiting"
  /\ started = FALSE
  /\ pc = [r \in Releasers |-> "idle"]
  /\ early = FALSE

\* store.ListWaitingRunsByJobIDs: held runs have never started.
List(r) ==
  /\ pc[r] = "idle"
  /\ run = "waiting"
  /\ ~started
  /\ pc' = [pc EXCEPT ![r] = "listed"]
  /\ UNCHANGED <<run, started, early>>

\* workflow.tryReleaseDependencyRuns: the move from waiting to queued.
Queue(r) ==
  /\ pc[r] = "listed"
  /\ pc' = [pc EXCEPT ![r] = "done"]
  /\ IF run = "waiting" /\ (Fenced => ~started)
       THEN /\ run' = "queued"
            /\ early' = (early \/ started)
       ELSE UNCHANGED <<run, early>>
  /\ UNCHANGED started

Start ==
  /\ run = "queued"
  /\ run' = "running"
  /\ started' = TRUE
  /\ UNCHANGED <<pc, early>>

\* The job opens an event wait.
Wait ==
  /\ run = "running"
  /\ run' = "waiting"
  /\ UNCHANGED <<started, pc, early>>

Next == (\E r \in Releasers : List(r) \/ Queue(r)) \/ Start \/ Wait

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ run \in {"waiting", "queued", "running"}
  /\ started \in BOOLEAN
  /\ pc \in [Releasers -> {"idle", "listed", "done"}]
  /\ early \in BOOLEAN

NeverResumesAWaitingStart == ~early

\* Every step of the held run is an edge of the run state machine.
RunMovesLegal == [][RunStep(run, run')]_vars
=============================================================================
