------------------------------ MODULE JobStats ------------------------------
(* The job stats rollup, folded by the outbox relay.

   A run that reaches a final state commits one outbox event. The relay reads a
   batch of unpublished events, adds each finished run to job_run_stats and marks
   the events published, all in the pass's transaction. A pass can be rolled back
   at any point, and a successor can take the relay over.

   Promise: the rollup counts every finished run exactly once.

   FoldWithMark = FALSE and Fenced = FALSE are the two ways the code could break
   it: folding in a transaction of its own, and folding in a pass that does not
   hold the relay fence. *)
EXTENDS Naturals

CONSTANTS Runs, Relays, MaxFence, MaxAborts, FoldWithMark, Fenced

VARIABLES
    finished,   \* runs whose final-state event is committed
    published,  \* runs whose event is marked published
    counted,    \* times each run was added to the rollup
    fence,      \* event_outbox_relay.fence
    held,       \* relays whose open pass holds the fence row FOR SHARE
    mine,       \* the fence each relay leads with
    batch,      \* the events a relay's open pass listed
    phase,      \* idle, listed, or folded (only without FoldWithMark)
    aborts

vars == <<finished, published, counted, fence, held, mine, batch, phase, aborts>>

TypeOK ==
    /\ finished \subseteq Runs
    /\ published \subseteq finished
    /\ counted \in [Runs -> Nat]
    /\ fence \in 0..MaxFence
    /\ held \subseteq Relays
    /\ mine \in [Relays -> 0..MaxFence]
    /\ batch \in [Relays -> SUBSET Runs]
    /\ phase \in [Relays -> {"idle", "listed", "folded"}]
    /\ aborts \in 0..MaxAborts

Init ==
    /\ finished = {}
    /\ published = {}
    /\ counted = [x \in Runs |-> 0]
    /\ fence = 0
    /\ held = {}
    /\ mine = [r \in Relays |-> 0]
    /\ batch = [r \in Relays |-> {}]
    /\ phase = [r \in Relays |-> "idle"]
    /\ aborts = 0

\* The statement that moves a run to a final state writes its event
\* (store.RunMoveEffects). No state has a move out of a final one.
Finish(x) ==
    /\ x \notin finished
    /\ finished' = finished \cup {x}
    /\ UNCHANGED <<published, counted, fence, held, mine, batch, phase, aborts>>

\* OutboxListener.TakeFence: the UPDATE waits for a pass holding the row.
TakeFence(r) ==
    /\ phase[r] = "idle"
    /\ held = {}
    /\ fence < MaxFence
    /\ fence' = fence + 1
    /\ mine' = [mine EXCEPT ![r] = fence + 1]
    /\ UNCHANGED <<finished, published, counted, held, batch, phase, aborts>>

\* Relay.pass: HoldOutboxFence, then ListPendingOutboxEvents.
List(r) ==
    /\ phase[r] = "idle"
    /\ mine[r] > 0
    /\ Fenced => mine[r] = fence
    /\ finished \ published # {}
    /\ held' = IF Fenced THEN held \cup {r} ELSE held
    /\ batch' = [batch EXCEPT ![r] = finished \ published]
    /\ phase' = [phase EXCEPT ![r] = "listed"]
    /\ UNCHANGED <<finished, published, counted, fence, mine, aborts>>

Add(set) == [x \in Runs |-> IF x \in set THEN counted[x] + 1 ELSE counted[x]]

\* The broken variant: FoldJobRunStats on a connection of its own.
FoldAlone(r) ==
    /\ ~FoldWithMark
    /\ phase[r] = "listed"
    /\ counted' = Add(batch[r])
    /\ phase' = [phase EXCEPT ![r] = "folded"]
    /\ UNCHANGED <<finished, published, fence, held, mine, batch, aborts>>

\* writeRows (FoldJobRunStats) and MarkOutboxEvents commit together.
Commit(r) ==
    /\ phase[r] = IF FoldWithMark THEN "listed" ELSE "folded"
    /\ counted' = IF FoldWithMark THEN Add(batch[r]) ELSE counted
    /\ published' = published \cup batch[r]
    /\ held' = held \ {r}
    /\ batch' = [batch EXCEPT ![r] = {}]
    /\ phase' = [phase EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<finished, fence, mine, aborts>>

\* The process dies, its session ends, or a statement of the pass fails: the
\* pass's transaction rolls back.
Abort(r) ==
    /\ phase[r] # "idle"
    /\ aborts < MaxAborts
    /\ aborts' = aborts + 1
    /\ held' = held \ {r}
    /\ batch' = [batch EXCEPT ![r] = {}]
    /\ phase' = [phase EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<finished, published, counted, fence, mine>>

Next ==
    \/ \E x \in Runs : Finish(x)
    \/ \E r \in Relays :
        TakeFence(r) \/ List(r) \/ FoldAlone(r) \/ Commit(r) \/ Abort(r)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A r \in Relays :
        WF_vars(TakeFence(r)) /\ WF_vars(List(r)) /\ WF_vars(FoldAlone(r)) /\ WF_vars(Commit(r))

CountedAtMostOnce == \A x \in Runs : counted[x] <= 1

PublishedIsCounted == \A x \in published : counted[x] >= 1

EveryFinishCounted == \A x \in Runs : (x \in finished) ~> (counted[x] = 1)
=============================================================================
