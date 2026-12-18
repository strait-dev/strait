---------------------------- MODULE StepWaitSend ----------------------------
\* An event sent to the wait of one pipeline step, while the pipeline can be canceled, an operator can
\* end the step by hand and the sending process can die.
CONSTANTS
  Atomic,    \* TRUE: the wait and its step are written in one transaction
  CheckRun,  \* TRUE: that transaction locks the pipeline run and refuses a finished one
  HandCloses \* TRUE: an operator who skips or completes the step closes its wait in the same transaction

VARIABLES
  pipeline,  \* "running" or "canceled"
  step,      \* "waiting", "completed" (by the event), "byhand" (skipped or completed by an operator) or "canceled"
  wait,      \* "waiting", "received" or "canceled"
  sender,    \* "idle", "marked" or "done"
  late       \* an event was received for a canceled pipeline

vars == <<pipeline, step, wait, sender, late>>

Init ==
  /\ pipeline = "running"
  /\ step = "waiting"
  /\ wait = "waiting"
  /\ sender = "idle"
  /\ late = FALSE

\* store.ReceiveEvents, under the lock of the run. It looks at the wait, and leaves a step that ended as it is.
Send ==
  /\ Atomic
  /\ sender = "idle"
  /\ wait = "waiting"
  /\ CheckRun => pipeline = "running"
  /\ wait' = "received"
  /\ step' = IF step = "waiting" THEN "completed" ELSE step
  /\ sender' = "done"
  /\ late' = (pipeline = "canceled")
  /\ UNCHANGED pipeline

\* The split send: the wait is marked first and its step is completed by a later call.
Mark ==
  /\ ~Atomic
  /\ sender = "idle"
  /\ wait = "waiting"
  /\ wait' = "received"
  /\ sender' = "marked"
  /\ UNCHANGED <<pipeline, step, late>>

Complete ==
  /\ sender = "marked"
  /\ step' = IF step = "waiting" THEN "completed" ELSE step
  /\ sender' = "done"
  /\ UNCHANGED <<pipeline, wait, late>>

\* The process dies between the two writes.
Crash ==
  /\ sender = "marked"
  /\ sender' = "done"
  /\ UNCHANGED <<pipeline, step, wait, late>>

\* A cancel ends the pipeline run first, then its steps and waits.
CancelRun ==
  /\ pipeline = "running"
  /\ pipeline' = "canceled"
  /\ UNCHANGED <<step, wait, sender, late>>

CancelRest ==
  /\ pipeline = "canceled"
  /\ step = "waiting" \/ wait = "waiting"
  /\ step' = IF step = "waiting" THEN "canceled" ELSE step
  /\ wait' = IF wait = "waiting" THEN "canceled" ELSE wait
  /\ UNCHANGED <<pipeline, sender, late>>

\* StepCallback.SkipStep and ForceCompleteStep, and the skip of the steps after a failed one, under the lock of the
\* run.
EndByHand ==
  /\ pipeline = "running"
  /\ step = "waiting"
  /\ step' = "byhand"
  /\ wait' = IF HandCloses /\ wait = "waiting" THEN "canceled" ELSE wait
  /\ UNCHANGED <<pipeline, sender, late>>

Next == EndByHand \/ Send \/ Mark \/ Complete \/ Crash \/ CancelRun \/ CancelRest

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ pipeline \in {"running", "canceled"}
  /\ step \in {"waiting", "completed", "byhand", "canceled"}
  /\ wait \in {"waiting", "received", "canceled"}
  /\ sender \in {"idle", "marked", "done"}
  /\ late \in BOOLEAN

\* A running pipeline never holds a step on a wait that was already received.
NotStranded == (pipeline = "running" /\ sender = "done" /\ wait = "received") => step = "completed"

NoLateReceive == ~late

\* A step that ended in a running pipeline leaves no wait behind that takes the next event of its key.
NoDeadWait == (pipeline = "running" /\ step # "waiting") => wait # "waiting"
=============================================================================
