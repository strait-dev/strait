---------------------------- MODULE StepWaitSend ----------------------------
\* An event sent to the wait of one workflow step, while the workflow can be canceled and the
\* sending process can die.
CONSTANTS
  Atomic,    \* TRUE: the wait and its step are written in one transaction
  CheckRun   \* TRUE: that transaction locks the workflow run and refuses a finished one

VARIABLES
  workflow,  \* "running" or "canceled"
  step,      \* "waiting", "completed" or "canceled"
  wait,      \* "waiting", "received" or "canceled"
  sender,    \* "idle", "marked" or "done"
  late       \* an event was received for a canceled workflow

vars == <<workflow, step, wait, sender, late>>

Init ==
  /\ workflow = "running"
  /\ step = "waiting"
  /\ wait = "waiting"
  /\ sender = "idle"
  /\ late = FALSE

\* store.ReceiveEventAndCompleteStep.
Send ==
  /\ Atomic
  /\ sender = "idle"
  /\ wait = "waiting"
  /\ step = "waiting"
  /\ CheckRun => workflow = "running"
  /\ wait' = "received"
  /\ step' = "completed"
  /\ sender' = "done"
  /\ late' = (workflow = "canceled")
  /\ UNCHANGED workflow

\* The split send: the wait is marked first and its step is completed by a later call.
Mark ==
  /\ ~Atomic
  /\ sender = "idle"
  /\ wait = "waiting"
  /\ wait' = "received"
  /\ sender' = "marked"
  /\ UNCHANGED <<workflow, step, late>>

Complete ==
  /\ sender = "marked"
  /\ step' = IF step = "waiting" THEN "completed" ELSE step
  /\ sender' = "done"
  /\ UNCHANGED <<workflow, wait, late>>

\* The process dies between the two writes.
Crash ==
  /\ sender = "marked"
  /\ sender' = "done"
  /\ UNCHANGED <<workflow, step, wait, late>>

\* A cancel ends the workflow run first, then its steps and waits.
CancelRun ==
  /\ workflow = "running"
  /\ workflow' = "canceled"
  /\ UNCHANGED <<step, wait, sender, late>>

CancelRest ==
  /\ workflow = "canceled"
  /\ step = "waiting" \/ wait = "waiting"
  /\ step' = IF step = "waiting" THEN "canceled" ELSE step
  /\ wait' = IF wait = "waiting" THEN "canceled" ELSE wait
  /\ UNCHANGED <<workflow, sender, late>>

Next == Send \/ Mark \/ Complete \/ Crash \/ CancelRun \/ CancelRest

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ workflow \in {"running", "canceled"}
  /\ step \in {"waiting", "completed", "canceled"}
  /\ wait \in {"waiting", "received", "canceled"}
  /\ sender \in {"idle", "marked", "done"}
  /\ late \in BOOLEAN

\* A running workflow never holds a step on a wait that was already received.
NotStranded == (workflow = "running" /\ sender = "done" /\ wait = "received") => step = "completed"

NoLateReceive == ~late
=============================================================================
