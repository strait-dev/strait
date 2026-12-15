------------------------------- MODULE CostGate -------------------------------
(* One job step of a pipeline behind a cost gate. A person or the timeout approves the cost, and the
   step then runs its job once: at once, or later when the run was paused or another step had the only
   place. The process that decides can die, and the repair pass can start steps too. *)
EXTENDS Naturals

CONSTANTS
  OneCommit, \* TRUE: the approval and the progress of the step commit together
  Remembers  \* TRUE: a step that starts looks for an approval it was given before

VARIABLES
  step,     \* "ready" (no start time), "asking", "started" or "refused"
  approval, \* "none", "open", "given" or "refused"
  owed,     \* a process stored the approval and has not moved the step yet
  blocked,  \* the run is paused, or at a limit
  blocks,   \* how many more times the run becomes blocked
  asks,     \* how many times the cost was asked for
  jobs,     \* job runs of the step
  kills     \* how many more processes may die

vars == <<step, approval, owed, blocked, blocks, asks, jobs, kills>>

Init ==
  /\ step = "ready"
  /\ approval = "none"
  /\ owed = FALSE
  /\ blocked = FALSE
  /\ blocks = 1
  /\ asks = 0
  /\ jobs = 0
  /\ kills = 1

\* startReady: the engine starts a step that waits for nothing. holdAtCostGate asks for the approval
\* of its cost, unless it was given.
Start ==
  /\ step = "ready"
  /\ ~blocked
  /\ IF approval = "given" /\ Remembers
     THEN /\ step' = "started"
          /\ jobs' = jobs + 1
          /\ UNCHANGED <<approval, asks>>
     ELSE /\ step' = "asking"
          /\ approval' = IF approval = "none" THEN "open" ELSE approval
          /\ asks' = asks + 1
          /\ UNCHANGED jobs
  /\ UNCHANGED <<owed, blocked, blocks, kills>>

\* resolveApprovals releases the step and starts it when the run allows.
Released ==
  /\ step' = IF blocked THEN "ready" ELSE "started"
  /\ jobs' = IF blocked THEN jobs ELSE jobs + 1

\* An answer, or the timeout of a gate that passes when nobody answers.
Approve ==
  /\ approval = "open"
  /\ approval' = "given"
  /\ IF OneCommit
     THEN Released /\ UNCHANGED owed
     ELSE owed' = TRUE /\ UNCHANGED <<step, jobs>>
  /\ UNCHANGED <<blocked, blocks, asks, kills>>

\* The second commit of a decision that has two.
Progress ==
  /\ owed
  /\ owed' = FALSE
  /\ Released
  /\ UNCHANGED <<approval, blocked, blocks, asks, kills>>

Kill ==
  /\ owed
  /\ kills > 0
  /\ kills' = kills - 1
  /\ owed' = FALSE
  /\ UNCHANGED <<step, approval, blocked, blocks, asks, jobs>>

Reject ==
  /\ approval = "open"
  /\ approval' = "refused"
  /\ step' = "refused"
  /\ UNCHANGED <<owed, blocked, blocks, asks, jobs, kills>>

Block ==
  /\ ~blocked
  /\ blocks > 0
  /\ blocks' = blocks - 1
  /\ blocked' = TRUE
  /\ UNCHANGED <<step, approval, owed, asks, jobs, kills>>

Unblock ==
  /\ blocked
  /\ blocked' = FALSE
  /\ UNCHANGED <<step, approval, owed, blocks, asks, jobs, kills>>

Next == Start \/ Approve \/ Progress \/ Kill \/ Reject \/ Block \/ Unblock

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ step \in {"ready", "asking", "started", "refused"}
  /\ approval \in {"none", "open", "given", "refused"}
  /\ owed \in BOOLEAN
  /\ blocked \in BOOLEAN
  /\ blocks \in 0..1
  /\ asks \in Nat
  /\ jobs \in Nat
  /\ kills \in 0..1

\* The job runs at most once, and only after its cost was approved.
RunsOnce == jobs <= 1 /\ (jobs = 1 => approval = "given")

AskedOnce == asks <= 1

\* A step never waits for an approval that was given, with no process left to move it.
NotStranded == (approval = "given" /\ ~owed) => step \in {"ready", "started"}
=============================================================================
