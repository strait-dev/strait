------------------------------- MODULE JobChain -------------------------------
\* A run that chains to another job ends. What it chains to must start exactly once, however a
\* process dies between the commit that ends the run and the start of the chained run.
\*
\* The ending move writes a pending-chain row in its own statement. The process that ended the run
\* starts the chain at once and then deletes the row. A relay starts the chain of every row it
\* finds. A start claims the key chain:<run id>, so a second start of the same end starts nothing.
EXTENDS Naturals

CONSTANTS
  Durable,   \* TRUE: the ending move writes the pending-chain row
  Keyed,     \* TRUE: a start claims a key, so a repeat starts nothing
  MaxCrashes

VARIABLES
  run,       \* "open" or "ended"
  pending,   \* the pending-chain row exists
  mem,       \* the process that ended the run still means to start the chain
  claimed,   \* the key chain:<run id> is held
  chained,   \* chained runs created
  crashes

vars == <<run, pending, mem, claimed, chained, crashes>>

Init ==
  /\ run = "open"
  /\ pending = FALSE
  /\ mem = FALSE
  /\ claimed = FALSE
  /\ chained = 0
  /\ crashes = 0

\* store.RunMoveEffects: the run_chain effect commits with the move that ends the run.
End ==
  /\ run = "open"
  /\ run' = "ended"
  /\ pending' = Durable
  /\ mem' = TRUE
  /\ UNCHANGED <<claimed, chained, crashes>>

\* A start: runs.Chain.Enqueue and runs.Chain.TriggerWorkflow create the chained run once per key.
Start ==
  IF Keyed
    THEN IF claimed THEN UNCHANGED <<claimed, chained>>
         ELSE /\ claimed' = TRUE
              /\ chained' = chained + 1
    ELSE /\ UNCHANGED claimed
         /\ chained' = chained + 1

\* worker.OnCompleteTrigger, in the process that ended the run.
InlineStart ==
  /\ mem
  /\ run = "ended"
  /\ Start
  /\ UNCHANGED <<run, pending, mem, crashes>>

\* worker.OnCompleteTrigger finished: store.FinishRunChain deletes the row.
InlineFinish ==
  /\ mem
  /\ run = "ended"
  /\ claimed
  /\ mem' = FALSE
  /\ pending' = FALSE
  /\ UNCHANGED <<run, claimed, chained, crashes>>

\* The process dies: what it meant to do is gone.
Crash ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ mem' = FALSE
  /\ UNCHANGED <<run, pending, claimed, chained>>

\* scheduler.ChainRelay: starts the chain of a row nobody finished, then deletes it.
RelayStart ==
  /\ pending
  /\ Start
  /\ UNCHANGED <<run, pending, mem, crashes>>

RelayFinish ==
  /\ pending
  /\ claimed
  /\ pending' = FALSE
  /\ UNCHANGED <<run, mem, claimed, chained, crashes>>

Next == End \/ InlineStart \/ InlineFinish \/ Crash \/ RelayStart \/ RelayFinish

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(InlineStart) /\ WF_vars(InlineFinish)
  /\ WF_vars(RelayStart) /\ WF_vars(RelayFinish)
  /\ WF_vars(End)

TypeOK ==
  /\ run \in {"open", "ended"}
  /\ pending \in BOOLEAN
  /\ mem \in BOOLEAN
  /\ claimed \in BOOLEAN
  /\ chained \in 0..3
  /\ crashes \in 0..MaxCrashes

StartsAtMostOnce == chained <= 1

\* An ended run always ends up with its chained run.
EndedRunChains == (run = "ended") ~> (chained = 1)
=============================================================================
