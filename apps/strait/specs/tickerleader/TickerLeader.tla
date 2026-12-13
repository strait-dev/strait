---------------------------- MODULE TickerLeader ----------------------------
(***************************************************************************)
(* The ready-event log shows events to a claim in ticks: an event is in    *)
(* the first tick that begins after the event committed. One engine, the   *)
(* holder of an advisory lock, runs the background of the log: it ticks,   *)
(* and it rotates the event tables. A claim on any process forces a tick   *)
(* of its own before it answers that there is nothing.                     *)
(*                                                                         *)
(* The holder's process can be killed, and the network of its lock session *)
(* can die silently. Between two holders nobody runs the background. The   *)
(* model asks what a claim sees then, and whether two engines ever rotate  *)
(* together.                                                               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Engines,
    Events,
    DetectAfter,  \* silence after which a holder drops its session and stops
    ReleaseAfter, \* silence after which the server ends the session
    MaxSilence,
    Cuts,         \* how many lock sessions lose their network
    Kills,        \* how often an engine is killed and started again
    Periods,      \* how often the tables become due for a rotation
    ForceTicks,   \* a claim forces a tick before it reads
    RowLock       \* a rotation reads again, under the queue's row lock, whether it is due

VARIABLES
    holder,    \* the engine whose session holds the lock on the server, or none
    pc,        \* standby, leading, lost or down
    cut,       \* the engine whose lock session lost its network, or none
    silence,   \* ticks of time since the network was lost
    cutsLeft, killsLeft,
    event,     \* none, committed, ticked (a batch shows it) or claimed
    claim,     \* idle, began or forced: one claim of a process that need not be an engine
    since,     \* the events that were committed when the claim began
    hidden,    \* a claim answered "nothing more" while one of those was in no tick
    due,       \* rotation periods that have passed
    rotated,   \* rotations made
    rotating   \* engines with a rotation under way

vars == <<holder, pc, cut, silence, cutsLeft, killsLeft, event, claim, since, hidden, due, rotated, rotating>>
lead == <<holder, pc, cut, silence, cutsLeft, killsLeft>>
log == <<event, claim, since, hidden>>
tables == <<due, rotated, rotating>>

None == "none"
In(state) == {e \in Events : event[e] = state}

Init ==
    /\ holder = None /\ cut = None /\ silence = 0 /\ cutsLeft = Cuts /\ killsLeft = Kills
    /\ pc = [p \in Engines |-> "standby"]
    /\ event = [e \in Events |-> "none"]
    /\ claim = "idle" /\ since = {} /\ hidden = FALSE
    /\ due = 0 /\ rotated = 0 /\ rotating = {}

\* A tick shows every event committed before it.
ShowCommitted == event' = [e \in Events |-> IF event[e] = "committed" THEN "ticked" ELSE event[e]]

------------------------------------------------------------------------------
\* Leading.

Acquire(p) ==
    /\ pc[p] = "standby" /\ holder = None
    /\ holder' = p /\ pc' = [pc EXCEPT ![p] = "leading"]
    /\ UNCHANGED <<cut, silence, cutsLeft, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

\* The network of the holder's lock session goes silent. Its other sessions still work.
Cut ==
    /\ cutsLeft > 0 /\ cut = None /\ holder # None /\ pc[holder] = "leading"
    /\ cut' = holder /\ silence' = 0 /\ cutsLeft' = cutsLeft - 1
    /\ UNCHANGED <<holder, pc, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

\* DetectAfter is the latest a ping can time out, ReleaseAfter the earliest the server
\* gives the session up.
Pass ==
    /\ cut # None /\ silence < MaxSilence
    /\ pc[cut] = "leading" => silence < DetectAfter
    /\ silence' = silence + 1
    /\ UNCHANGED <<holder, pc, cut, cutsLeft, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

\* The ping times out: the context of the background ends, and a rotation with it.
Detect(p) ==
    /\ cut = p /\ pc[p] = "leading" /\ silence >= DetectAfter
    /\ pc' = [pc EXCEPT ![p] = "lost"]
    /\ cut' = IF holder = p THEN cut ELSE None
    /\ rotating' = rotating \ {p}
    /\ UNCHANGED <<holder, silence, cutsLeft, killsLeft, due, rotated>> /\ UNCHANGED log

ServerReleases ==
    /\ cut # None /\ holder = cut /\ silence >= ReleaseAfter
    /\ holder' = None
    /\ cut' = IF pc[cut] = "leading" THEN cut ELSE None
    /\ UNCHANGED <<pc, silence, cutsLeft, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

Rejoin(p) ==
    /\ pc[p] = "lost"
    /\ pc' = [pc EXCEPT ![p] = "standby"]
    /\ UNCHANGED <<holder, cut, silence, cutsLeft, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

\* A kill closes the sockets, so the server frees the lock at once, unless the session's
\* network is gone. The open transaction rolls back.
Kill(p) ==
    /\ killsLeft > 0 /\ pc[p] # "down"
    /\ killsLeft' = killsLeft - 1
    /\ pc' = [pc EXCEPT ![p] = "down"]
    /\ rotating' = rotating \ {p}
    /\ holder' = IF holder = p /\ cut # p THEN None ELSE holder
    /\ cut' = IF cut = p /\ holder # p THEN None ELSE cut
    /\ UNCHANGED <<silence, cutsLeft, due, rotated>> /\ UNCHANGED log

Start(p) ==
    /\ pc[p] = "down"
    /\ pc' = [pc EXCEPT ![p] = "standby"]
    /\ UNCHANGED <<holder, cut, silence, cutsLeft, killsLeft>> /\ UNCHANGED log /\ UNCHANGED tables

------------------------------------------------------------------------------
\* Events, ticks and claims.

Commit(e) ==
    /\ event[e] = "none"
    /\ event' = [event EXCEPT ![e] = "committed"]
    /\ UNCHANGED <<claim, since, hidden>> /\ UNCHANGED lead /\ UNCHANGED tables

\* The background tick. It is what shows an event for which no claim comes.
BackgroundTick(p) ==
    /\ pc[p] = "leading" /\ In("committed") # {}
    /\ ShowCommitted
    /\ UNCHANGED <<claim, since, hidden>> /\ UNCHANGED lead /\ UNCHANGED tables

ClaimBegins ==
    /\ claim = "idle" /\ In("committed") \cup In("ticked") # {}
    /\ claim' = "began" /\ since' = In("committed")
    /\ UNCHANGED <<event, hidden>> /\ UNCHANGED lead /\ UNCHANGED tables

\* The forced tick is a transaction of its own, committed before the receive starts.
ClaimForces ==
    /\ claim = "began" /\ ForceTicks
    /\ ShowCommitted /\ claim' = "forced"
    /\ UNCHANGED <<since, hidden>> /\ UNCHANGED lead /\ UNCHANGED tables

\* The claim reads what the ticks show and answers.
ClaimReceives ==
    /\ claim = IF ForceTicks THEN "forced" ELSE "began"
    /\ event' = [e \in Events |-> IF event[e] = "ticked" THEN "claimed" ELSE event[e]]
    /\ hidden' = (hidden \/ since \cap In("committed") # {})
    /\ claim' = "idle" /\ since' = {}
    /\ UNCHANGED lead /\ UNCHANGED tables

------------------------------------------------------------------------------
\* Rotation.

PeriodPasses ==
    /\ due < Periods /\ due = rotated
    /\ due' = due + 1
    /\ UNCHANGED <<rotated, rotating>> /\ UNCHANGED lead /\ UNCHANGED log

\* Maintain lists the queues that are due and calls the rotation of each.
RotationBegins(p) ==
    /\ pc[p] = "leading" /\ p \notin rotating /\ rotated < due
    /\ rotating' = rotating \cup {p}
    /\ UNCHANGED <<due, rotated>> /\ UNCHANGED lead /\ UNCHANGED log

RotationCommits(p) ==
    /\ p \in rotating
    /\ rotated' = IF RowLock /\ rotated >= due THEN rotated ELSE rotated + 1
    /\ rotating' = rotating \ {p}
    /\ UNCHANGED due /\ UNCHANGED lead /\ UNCHANGED log

Next ==
    \/ \E p \in Engines :
        \/ Acquire(p) \/ Detect(p) \/ Rejoin(p) \/ Kill(p) \/ Start(p)
        \/ BackgroundTick(p) \/ RotationBegins(p) \/ RotationCommits(p)
    \/ \E e \in Events : Commit(e)
    \/ Cut \/ Pass \/ ServerReleases \/ ClaimBegins \/ ClaimForces \/ ClaimReceives \/ PeriodPasses

\* No claim is ever promised: what the log owes an event without one is the background's.
\* The tick and the rotation are fair over all engines, not for each: which one leads changes.
Fairness ==
    /\ WF_vars(Pass) /\ WF_vars(ServerReleases)
    /\ \A p \in Engines :
        /\ WF_vars(Detect(p)) /\ WF_vars(Rejoin(p)) /\ WF_vars(Start(p)) /\ WF_vars(RotationCommits(p))
    /\ WF_vars(\E p \in Engines : Acquire(p))
    /\ WF_vars(\E p \in Engines : BackgroundTick(p))
    /\ WF_vars(\E p \in Engines : RotationBegins(p))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ holder \in Engines \cup {None} /\ cut \in Engines \cup {None}
    /\ pc \in [Engines -> {"standby", "leading", "lost", "down"}]
    /\ silence \in 0..MaxSilence /\ cutsLeft \in 0..Cuts /\ killsLeft \in 0..Kills
    /\ event \in [Events -> {"none", "committed", "ticked", "claimed"}]
    /\ claim \in {"idle", "began", "forced"} /\ since \subseteq Events /\ hidden \in BOOLEAN
    /\ due \in 0..Periods /\ rotated \in 0..(Periods + Cardinality(Engines)) /\ rotating \subseteq Engines

\* With or without a leader, a claim never misses an event committed before it began.
AClaimSeesWhatCommitted == ~hidden

AtMostOneTicker == Cardinality({p \in Engines : pc[p] = "leading"}) <= 1
AtMostOneRotation == Cardinality(rotating) <= 1

\* A period gets one rotation, whoever thinks it leads: a second one would empty a table
\* a period early.
OneRotationPerPeriod == rotated <= due

\* An event is shown even when no claim comes, and a due rotation is made.
EveryEventIsTicked == \A e \in Events : event[e] = "committed" ~> event[e] \in {"ticked", "claimed"}
EveryPeriodRotates == (rotated < due) ~> (rotated >= due)
===============================================================================
