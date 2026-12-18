----------------------------- MODULE Retention -----------------------------
\* One idempotency key and the run it started, with run retention, triggers that
\* send the key again, and the sweep of the run's ready-event rows. A dead-letter
\* replay creates a new run without the key (api.newReplayRun) and leaves the
\* first run final, so it does not appear here; InPlaceReplay switches on the
\* in-place requeue an earlier version of the code did, as a mutation.
\*
\* Time is a counter. A key is good for KeyWindow ticks after its run finishes.
\*
\* The run's journal (workflow_run_steps) is one more child table: a call saves
\* steps while the run is queued, the delete takes them with the run
\* (JournalWithRun), and the day partition of the run's id may be dropped once
\* it is empty (DropOnlyEmpty). A step saved after its day is dropped goes to the
\* default partition, so it is still the run's.
\*
\* With Events there is also one event with a retention of its own. The sweep of
\* events first asks how far the analytics export is behind, in a read of its own,
\* and deletes nothing while an event older than ExportLag waits for it.

EXTENDS Naturals, RunFSM

CONSTANTS
  Retention,     \* the project's run retention, in ticks
  KeyWindow,     \* ticks a finished run answers its idempotency key
  EngineWindow,  \* ticks ready-event rows are kept after the run ends
  MaxTime,
  Floor,         \* TRUE: a run is never deleted inside its key window
  Recheck,       \* TRUE: the delete rechecks the row it locked
  InPlaceReplay, \* TRUE: a replay requeues the dead letter in place (not the code)
  JournalWithRun, \* TRUE: the delete of a run deletes its journal rows (runDeleteSQL)
  DropOnlyEmpty,  \* TRUE: a day partition is dropped only when it holds no row
  Events,         \* TRUE: an event with its export and its sweep is modelled too
  EventKeep,      \* ticks an event is kept
  ExportLag,      \* ticks the export may be behind before the sweep of events stops
  EventGate,      \* TRUE: the sweep asks for the lag before it deletes
  CutoffOfGate    \* TRUE: what is old enough is counted from the moment the lag was read

VARIABLES
  now,
  run,          \* "queued", "final" or "gone": the first run of the key
  finishedAt,
  emitted,      \* the dedup row of the run's ready event exists
  picked,       \* retention chose the run and has not deleted it yet
  starts,       \* runs the key has started
  keyEnds,      \* last tick at which the key still names the first run
  doubled,      \* TRUE once the key started a second run inside its window
  killedLive,   \* TRUE once retention deleted an unfinished run
  journal,      \* the run has journal rows
  inDay,        \* those rows sit in the day partition of the run's id (else the default one)
  day,          \* "live" or "dropped": the day partition of the run's id
  lostSteps,    \* TRUE once a drop took journal rows of a run that was not deleted
  event,        \* "none", "waiting" for the export, "exported" or "gone"
  receivedAt,
  sweepAt,      \* when the running sweep of events read the lag, or NoSweep
  lostEvent     \* TRUE once an event was deleted that the export had not read

evars == <<event, receivedAt, sweepAt, lostEvent>>
vars == <<now, run, finishedAt, emitted, picked, starts, keyEnds, doubled, killedLive,
          journal, inDay, day, lostSteps, evars>>
jvars == <<journal, inDay, day, lostSteps>>
rvars == <<run, finishedAt, emitted, picked, starts, keyEnds, doubled, killedLive, jvars>>
NoSweep == MaxTime + 1

Init ==
  /\ now = 0
  /\ run = "queued"
  /\ finishedAt = 0
  /\ emitted = TRUE
  /\ picked = FALSE
  /\ starts = 1
  /\ keyEnds = MaxTime + KeyWindow
  /\ doubled = FALSE
  /\ killedLive = FALSE
  /\ journal = FALSE
  /\ inDay = FALSE
  /\ day = "live"
  /\ lostSteps = FALSE
  /\ event = "none" /\ receivedAt = 0 /\ sweepAt = NoSweep /\ lostEvent = FALSE

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<run, finishedAt, emitted, picked, starts, keyEnds, doubled, killedLive>>
  /\ UNCHANGED jvars

Finish ==
  /\ run = "queued"
  /\ run' = "final"
  /\ finishedAt' = now
  /\ keyEnds' = now + KeyWindow
  /\ UNCHANGED <<now, emitted, picked, starts, doubled, killedLive>>
  /\ UNCHANGED jvars

\* Mutation: replay of a dead letter in place. The same row is queued again, which
\* is not an edge of the run move table, and the requeue emits a ready event for its
\* new generation.
Replay ==
  /\ InPlaceReplay
  /\ run = "final"
  /\ run' = "queued"
  /\ emitted' = TRUE
  /\ keyEnds' = MaxTime + KeyWindow
  /\ UNCHANGED <<now, finishedAt, picked, starts, doubled, killedLive>>
  /\ UNCHANGED jvars

Eligible ==
  /\ run = "final"
  /\ now >= finishedAt + Retention
  /\ Floor => now >= finishedAt + KeyWindow

\* store.ListRetentionProjects and the choice of a batch.
Pick ==
  /\ ~picked
  /\ Eligible
  /\ picked' = TRUE
  /\ UNCHANGED <<now, run, finishedAt, emitted, starts, keyEnds, doubled, killedLive>>
  /\ UNCHANGED jvars

\* store.DeleteRetainedRuns: the rows are locked and the rule is applied again
\* in the statement that locks them, then deleted in that transaction.
Delete ==
  /\ picked
  /\ picked' = FALSE
  /\ IF run = "gone" \/ (Recheck /\ ~Eligible)
     THEN UNCHANGED <<run, killedLive, journal, inDay>>
     ELSE /\ run' = "gone"
          /\ killedLive' = (killedLive \/ run = "queued")
          /\ IF JournalWithRun
             THEN /\ journal' = FALSE
                  /\ inDay' = FALSE
             ELSE UNCHANGED <<journal, inDay>>
  /\ UNCHANGED <<now, finishedAt, emitted, starts, keyEnds, doubled, day, lostSteps>>

\* api trigger with the same key: store.GetRunByIdempotencyKey, else a new run.
Trigger ==
  /\ starts < 2
  /\ IF run = "queued" \/ (run = "final" /\ now < finishedAt + KeyWindow)
     THEN UNCHANGED <<starts, doubled>>
     ELSE /\ starts' = starts + 1
          /\ doubled' = (doubled \/ now < keyEnds)
  /\ UNCHANGED <<now, run, finishedAt, emitted, picked, keyEnds, killedLive>>
  /\ UNCHANGED jvars

\* store.SweepReadyEvents: the dedup row goes once its run ended EngineWindow ago.
SweepEngine ==
  /\ emitted
  /\ run # "queued"
  /\ now >= finishedAt + EngineWindow
  /\ emitted' = FALSE
  /\ UNCHANGED <<now, run, finishedAt, picked, starts, keyEnds, doubled, killedLive>>
  /\ UNCHANGED jvars

\* A call of the run saves a step: into the day partition while it exists, else
\* into the default partition.
Save ==
  /\ run = "queued"
  /\ journal' = TRUE
  /\ inDay' = (inDay \/ day = "live")
  /\ UNCHANGED <<now, run, finishedAt, emitted, picked, starts, keyEnds, doubled, killedLive, day, lostSteps>>

\* store.DropEmptyWorkflowJournalPartitions: under the locks of the journal and
\* the day, the day is checked and dropped. Rows in it go with the table.
DropDay ==
  /\ day = "live"
  /\ DropOnlyEmpty => ~inDay
  /\ day' = "dropped"
  /\ lostSteps' = (lostSteps \/ (inDay /\ run # "gone"))
  /\ inDay' = FALSE
  /\ journal' = (journal /\ ~inDay)
  /\ UNCHANGED <<now, run, finishedAt, emitted, picked, starts, keyEnds, doubled, killedLive>>

Receive ==
  /\ Events /\ event = "none"
  /\ event' = "waiting" /\ receivedAt' = now
  /\ UNCHANGED <<now, rvars, sweepAt, lostEvent>>

\* The export reads the event and marks it. An outage is this step not happening.
Export ==
  /\ event = "waiting"
  /\ event' = "exported"
  /\ UNCHANGED <<now, rvars, receivedAt, sweepAt, lostEvent>>

\* A pass of the sweep starts: it reads the clock and the lag. It stops here when an
\* event older than ExportLag waits.
StartSweep ==
  /\ Events /\ sweepAt = NoSweep
  /\ EventGate => ~(event = "waiting" /\ now > receivedAt + ExportLag)
  /\ sweepAt' = now
  /\ UNCHANGED <<now, rvars, event, receivedAt, lostEvent>>

\* A batch of the pass, in a transaction of its own and at any later time.
DeleteEvent ==
  /\ sweepAt # NoSweep /\ event \in {"waiting", "exported"}
  /\ (IF CutoffOfGate THEN sweepAt ELSE now) >= receivedAt + EventKeep
  /\ event' = "gone"
  /\ lostEvent' = (event = "waiting")
  /\ UNCHANGED <<now, rvars, receivedAt, sweepAt>>

EndSweep ==
  /\ sweepAt # NoSweep /\ sweepAt' = NoSweep
  /\ UNCHANGED <<now, rvars, event, receivedAt, lostEvent>>

Next ==
  \/ (Tick \/ Finish \/ Replay \/ Pick \/ Delete \/ Trigger \/ SweepEngine \/ Save \/ DropDay)
       /\ UNCHANGED evars
  \/ Receive \/ Export \/ StartSweep \/ DeleteEvent \/ EndSweep

Spec == Init /\ [][Next]_vars

\* What each of this model's names stands for among the run states.
Lift(r) == IF r = "queued" THEN {"queued"} ELSE IF r = "final" THEN FinalRunStates ELSE {}

TypeOK ==
  /\ now \in 0..MaxTime
  /\ journal \in BOOLEAN
  /\ inDay \in BOOLEAN
  /\ day \in {"live", "dropped"}
  /\ run \in {"queued", "final", "gone"}
  /\ starts \in 1..2
  /\ event \in {"none", "waiting", "exported", "gone"} /\ sweepAt \in 0..NoSweep

\* The first run only takes edges of the run move table, and is deleted only once final.
RunMovesLegal ==
  [][run' = run \/ LiftedStep(Lift(run), Lift(run')) \/ (run = "final" /\ run' = "gone")]_vars

\* A key inside its window never starts a second run.
OneRunPerKeyWindow == ~doubled

\* Retention only deletes finished runs.
OnlyFinishedRunsDeleted == ~killedLive

\* A run that is not finished still has the record of its ready event.
LiveRunKeepsReadyEvent == run = "queued" => emitted
\* A deleted run leaves no journal row behind.
NoOrphanJournal == run = "gone" => ~journal

\* Dropping a day never takes a step of a run that still exists.
NoStepLost == ~lostSteps

\* No event is deleted before the export read it.
NoEventLostToTheExport == ~lostEvent
=============================================================================
