------------------------------- MODULE JobChain -------------------------------
\* A run that chains to another job or workflow ends. What it chains to must start exactly once,
\* however a process dies between the commit that ends the run and the start of the chained run,
\* and however long a start stalls.
\*
\* The ending move writes a pending-chain row in its own statement. The process that ended the run
\* starts the chain at once and then deletes the row. A relay starts the chain of every row it
\* finds, and a second relay pass can start it while a stalled first one is still running. A start
\* claims the key chain:<run id>, so a second start of the same end starts nothing.
\*
\* A chained job is created in the transaction that claims its key, so a start is one step. A
\* chained workflow is created by the engine after the claim committed, so a start is two steps,
\* and a claim that names no run yet is handed to the next start: that is what lets a crash between
\* the two steps be repaired. A unique index on the source run of a chained workflow run makes the
\* second creation fail whatever the order of the steps.
EXTENDS Naturals

CONSTANTS
  Durable,   \* TRUE: the ending move writes the pending-chain row
  Keyed,     \* TRUE: a start claims a key, so a repeat starts nothing
  Atomic,    \* TRUE: the claim and the chained run are one step, as for a chained job
  Fenced,    \* TRUE: the chained run cannot be created twice, as the unique index on a workflow run
  MaxCrashes

Starters == {"inline", "relay1", "relay2"}

VARIABLES
  run,       \* "open" or "ended"
  pending,   \* the pending-chain row exists
  mem,       \* the process that ended the run still means to start the chain
  pc,        \* where each starter is: "idle", "claimed", "done" or "dead"
  key,       \* the starter that holds chain:<run id>, or "none"
  keyRun,    \* the key names the run its holder created, not only a claim
  chained,   \* chained runs created
  crashes

vars == <<run, pending, mem, pc, key, keyRun, chained, crashes>>

Init ==
  /\ run = "open"
  /\ pending = FALSE
  /\ mem = FALSE
  /\ pc = [s \in Starters |-> "idle"]
  /\ key = "none"
  /\ keyRun = FALSE
  /\ chained = 0
  /\ crashes = 0

\* store.RunMoveEffects: the run_chain effect commits with the move that ends the run.
End ==
  /\ run = "open"
  /\ run' = "ended"
  /\ pending' = Durable
  /\ mem' = TRUE
  /\ UNCHANGED <<pc, key, keyRun, chained, crashes>>

\* The inline starter acts for the process that ended the run. A relay starter acts for a row.
Wants(s) == IF s = "inline" THEN mem /\ run = "ended" ELSE pending

\* A start finds the key answering with a run: nothing starts.
Answered == Keyed /\ key # "none" /\ keyRun

\* runs.Chain.Enqueue: the key claim and the run are one transaction.
ClaimAndCreate(s) ==
  /\ pc[s] = "idle"
  /\ Wants(s)
  /\ Atomic
  /\ IF Answered
       THEN UNCHANGED <<key, keyRun, chained>>
       ELSE /\ chained' = chained + 1
            /\ key' = IF Keyed THEN s ELSE key
            /\ keyRun' = IF Keyed THEN TRUE ELSE keyRun
  /\ pc' = [pc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<run, pending, mem, crashes>>

\* runs.Chain.TriggerWorkflow: the claim commits, taking over a claim that names no run.
Claim(s) ==
  /\ pc[s] = "idle"
  /\ Wants(s)
  /\ ~Atomic
  /\ IF Answered
       THEN /\ pc' = [pc EXCEPT ![s] = "done"]
            /\ UNCHANGED <<key, keyRun>>
       ELSE /\ pc' = [pc EXCEPT ![s] = "claimed"]
            /\ key' = IF Keyed THEN s ELSE key
            /\ keyRun' = IF Keyed THEN FALSE ELSE keyRun
  /\ UNCHANGED <<run, pending, mem, chained, crashes>>

\* workflow.Engine.TriggerWorkflow creates the run, then SetTriggerKeyRun names it on the key. The
\* unique index refuses a second run for the same source run.
Create(s) ==
  /\ pc[s] = "claimed"
  /\ ~Atomic
  /\ IF Fenced /\ chained >= 1
       THEN UNCHANGED <<chained, keyRun>>
       ELSE /\ chained' = chained + 1
            /\ keyRun' = IF Keyed /\ key = s THEN TRUE ELSE keyRun
  /\ pc' = [pc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<run, pending, mem, key, crashes>>

\* worker.OnCompleteTrigger finished: store.FinishRunChain deletes the row.
InlineFinish ==
  /\ mem
  /\ pc["inline"] = "done"
  /\ mem' = FALSE
  /\ pending' = FALSE
  /\ UNCHANGED <<run, pc, key, keyRun, chained, crashes>>

\* The process that ended the run dies: what it meant to do, and where it was, is gone.
Crash ==
  /\ crashes < MaxCrashes
  /\ mem
  /\ crashes' = crashes + 1
  /\ mem' = FALSE
  /\ pc' = [pc EXCEPT !["inline"] = IF pc["inline"] = "done" THEN "done" ELSE "dead"]
  /\ UNCHANGED <<run, pending, key, keyRun, chained>>

\* scheduler.ChainRelay: ChainingCallback.ChainRun finishes the row after a start that returned.
RelayFinish(s) ==
  /\ s # "inline"
  /\ pc[s] = "done"
  /\ pending
  /\ pending' = FALSE
  /\ UNCHANGED <<run, mem, pc, key, keyRun, chained, crashes>>

Next ==
  \/ End
  \/ InlineFinish
  \/ Crash
  \/ \E s \in Starters : ClaimAndCreate(s) \/ Claim(s) \/ Create(s)
  \/ \E s \in Starters \ {"inline"} : RelayFinish(s)

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(End) /\ WF_vars(InlineFinish)
  /\ \A s \in Starters : WF_vars(ClaimAndCreate(s)) /\ WF_vars(Claim(s)) /\ WF_vars(Create(s))
  /\ \A s \in Starters \ {"inline"} : WF_vars(RelayFinish(s))

TypeOK ==
  /\ run \in {"open", "ended"}
  /\ pending \in BOOLEAN
  /\ mem \in BOOLEAN
  /\ pc \in [Starters -> {"idle", "claimed", "done", "dead"}]
  /\ key \in Starters \cup {"none"}
  /\ keyRun \in BOOLEAN
  /\ chained \in 0..4
  /\ crashes \in 0..MaxCrashes

StartsAtMostOnce == chained <= 1

\* An ended run always ends up with its chained run.
EndedRunChains == (run = "ended") ~> (chained = 1)
=============================================================================
