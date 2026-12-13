---------------------------- MODULE RedisAdapter ----------------------------
(* The two protocols of the Redis adapter, checked one at a time (Part):

   "bus"      one node's pattern subscription, the invalidations it carries,
              and one key of the node's in-process (L1) cache: connection
              loss, the supervised resubscribe, the full in-process ring, the
              flush, and loads that run while all of that happens.

   "breaker"  the circuit breaker in front of Redis commands: trips, the
              cooldown, the half-open probe, and a probe whose caller gives
              up. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Part,              \* "bus" or "breaker"
    MaxVersion,        \* mutations of the cached row
    MaxFailures,       \* connection losses (bus) or Redis outages (breaker)
    RingSize,          \* invalidations one subscriber holds before it drops
    Threshold,         \* consecutive failures that open the breaker
    \* The design. FALSE is a realistic way to get the code wrong.
    Supervised,        \* a lost subscription is subscribed again
    SeesReconnect,     \* a lost connection is seen as a gap, never healed silently
    FlushAfterSubscribe, \* flush once the new subscription is confirmed
    DropMarksGap,      \* a dropped message counts as a gap
    FlushStopsLoads,   \* a load running across a flush does not store its value
    ProbeDetached,     \* the probe ignores its caller's cancellation
    ReleaseOnCancel,   \* a probe whose caller gave up still reports a result
    \* A promise about ordinary invalidation, outside the gap handling.
    InvalidationStopsLoads \* a load running across an invalidation does not store

None == 0
NoLoad == [ver |-> None, void |-> FALSE]

VARIABLES
    \* bus
    db,          \* the row's current version
    unpublished, \* committed versions whose invalidation is not published yet
    sub,         \* "down", "up", or "broken" (dead, not noticed yet)
    ring,        \* invalidations received and not yet applied
    gap,         \* the node knows it may have missed messages and must flush
    l1,          \* the cached version, or None
    load,        \* the running load, or NoLoad
    lost,        \* newest version whose invalidation never reached the node
    failures,
    \* breaker
    breaker,     \* "closed", "open" or "halfopen"
    streak,      \* consecutive failures while closed
    cooled,      \* the open delay has passed
    probe,       \* "none", "inflight", or "abandoned" (permit never returned)
    redisUp

busVars == <<db, unpublished, sub, ring, gap, l1, load, lost>>
breakerVars == <<breaker, streak, cooled, probe, redisUp>>
vars == <<db, unpublished, sub, ring, gap, l1, load, lost, failures,
          breaker, streak, cooled, probe, redisUp>>

Init ==
    /\ db = 1
    /\ unpublished = {}
    /\ sub = "down"
    /\ ring = <<>>
    /\ gap = FALSE
    /\ l1 = None
    /\ load = NoLoad
    /\ lost = None
    /\ failures = 0
    /\ breaker = "closed"
    /\ streak = 0
    /\ cooled = FALSE
    /\ probe = "none"
    /\ redisUp = TRUE

Max(a, b) == IF a > b THEN a ELSE b

-----------------------------------------------------------------------------
\* Bus: producers.

\* A write commits.
Mutate ==
    /\ db < MaxVersion
    /\ db' = db + 1
    /\ unpublished' = unpublished \cup {db + 1}
    /\ UNCHANGED <<sub, ring, gap, l1, load, lost, failures>>

\* cache.Bus.PublishInvalidate. Redis delivers only to a live subscription. A
\* full ring drops its oldest message (pubsub.ring.push).
Publish(v) ==
    /\ v \in unpublished
    /\ unpublished' = unpublished \ {v}
    /\ IF sub = "up"
       THEN IF Len(ring) < RingSize
            THEN /\ ring' = Append(ring, v)
                 /\ UNCHANGED <<gap, lost>>
            ELSE /\ ring' = Append(Tail(ring), v)
                 /\ lost' = Max(lost, Head(ring))
                 /\ gap' = (gap \/ DropMarksGap)
       ELSE /\ lost' = Max(lost, v)
            /\ UNCHANGED <<ring, gap>>
    /\ UNCHANGED <<db, sub, l1, load, failures>>

\* Bus: the connection.

\* Redis restarts or the network drops the pattern subscription.
ConnectionBreaks ==
    /\ sub = "up"
    /\ failures < MaxFailures
    /\ failures' = failures + 1
    /\ sub' = "broken"
    /\ UNCHANGED <<db, unpublished, ring, gap, l1, load, lost>>

\* pubsub.patternConn.receive returns an error or misses its pong. A client
\* library that reconnects on its own goes straight back to "up" instead.
Notice ==
    /\ sub = "broken"
    /\ sub' = IF SeesReconnect THEN "down" ELSE "up"
    /\ UNCHANGED <<db, unpublished, ring, gap, l1, load, lost, failures>>

Void(l) == IF l = NoLoad THEN NoLoad ELSE [l EXCEPT !.void = FlushStopsLoads]

\* pubsub.patternConn.supervise: subscribe, wait for the confirmation, then
\* tell every subscriber it may have missed messages.
Subscribe ==
    /\ sub = "down"
    /\ Supervised \/ failures = 0
    /\ sub' = "up"
    /\ IF FlushAfterSubscribe
       THEN /\ gap' = TRUE
            /\ UNCHANGED <<l1, load>>
       ELSE \* flushed on the way down, before the subscription exists again
            /\ UNCHANGED <<gap, l1, load>>
    /\ UNCHANGED <<db, unpublished, ring, lost, failures>>

FlushEarly ==
    /\ ~FlushAfterSubscribe
    /\ sub = "down"
    /\ l1 # None \/ load # NoLoad
    /\ l1' = None
    /\ load' = Void(load)
    /\ UNCHANGED <<db, unpublished, sub, ring, gap, lost, failures>>

\* cache.Bus.Run on a gap signal: cache.Registry.FlushLocal.
Flush ==
    /\ gap
    /\ sub = "up"
    /\ gap' = FALSE
    /\ l1' = None
    /\ load' = Void(load)
    /\ UNCHANGED <<db, unpublished, sub, ring, lost, failures>>

\* cache.Registry.Handle applies one invalidation.
Deliver ==
    /\ ring # <<>>
    /\ ring' = Tail(ring)
    /\ l1' = None
    /\ load' = IF InvalidationStopsLoads /\ load # NoLoad
               THEN [load EXCEPT !.void = TRUE]
               ELSE load
    /\ UNCHANGED <<db, unpublished, sub, gap, lost, failures>>

\* cache.Tier load on a miss: read the database, store later.
StartLoad ==
    /\ l1 = None
    /\ load = NoLoad
    /\ load' = [ver |-> db, void |-> FALSE]
    /\ UNCHANGED <<db, unpublished, sub, ring, gap, l1, lost, failures>>

FinishLoad ==
    /\ load # NoLoad
    /\ l1' = IF load.void THEN l1 ELSE load.ver
    /\ load' = NoLoad
    /\ UNCHANGED <<db, unpublished, sub, ring, gap, lost, failures>>

BusNext ==
    /\ Part = "bus"
    /\ \/ Mutate
       \/ \E v \in 1..MaxVersion : Publish(v)
       \/ ConnectionBreaks
       \/ Notice
       \/ Subscribe
       \/ FlushEarly
       \/ Flush
       \/ Deliver
       \/ StartLoad
       \/ FinishLoad
    /\ UNCHANGED breakerVars

-----------------------------------------------------------------------------
\* Breaker (redisadapter.Adapter's hook).

RedisFails ==
    /\ redisUp
    /\ failures < MaxFailures
    /\ failures' = failures + 1
    /\ redisUp' = FALSE
    /\ UNCHANGED <<breaker, streak, cooled, probe>>

RedisRecovers ==
    /\ ~redisUp
    /\ redisUp' = TRUE
    /\ UNCHANGED <<breaker, streak, cooled, probe, failures>>

\* A command while closed, bounded by its deadline.
Call ==
    /\ breaker = "closed"
    /\ IF redisUp
       THEN /\ streak' = 0
            /\ UNCHANGED <<breaker, cooled>>
       ELSE IF streak + 1 >= Threshold
            THEN /\ breaker' = "open"
                 /\ cooled' = FALSE
                 /\ streak' = 0
            ELSE /\ streak' = streak + 1
                 /\ UNCHANGED <<breaker, cooled>>
    /\ UNCHANGED <<probe, redisUp, failures>>

Cooldown ==
    /\ breaker = "open"
    /\ ~cooled
    /\ cooled' = TRUE
    /\ UNCHANGED <<breaker, streak, probe, redisUp, failures>>

\* The first command after the delay becomes the only probe.
StartProbe ==
    /\ breaker = "open"
    /\ cooled
    /\ breaker' = "halfopen"
    /\ probe' = "inflight"
    /\ UNCHANGED <<streak, cooled, redisUp, failures>>

ProbeAnswers ==
    /\ probe = "inflight"
    /\ probe' = "none"
    /\ breaker' = IF redisUp THEN "closed" ELSE "open"
    /\ cooled' = FALSE
    /\ UNCHANGED <<streak, redisUp, failures>>

\* The request that carried the probe is canceled before Redis answered.
ProbeCallerGivesUp ==
    /\ ~ProbeDetached
    /\ probe = "inflight"
    /\ IF ReleaseOnCancel
       THEN /\ probe' = "none"
            /\ breaker' = "open"
            /\ cooled' = FALSE
       ELSE /\ probe' = "abandoned"
            /\ UNCHANGED <<breaker, cooled>>
    /\ UNCHANGED <<streak, redisUp, failures>>

BreakerNext ==
    /\ Part = "breaker"
    /\ \/ RedisFails
       \/ RedisRecovers
       \/ Call
       \/ Cooldown
       \/ StartProbe
       \/ ProbeAnswers
       \/ ProbeCallerGivesUp
    /\ UNCHANGED busVars

-----------------------------------------------------------------------------
Next == BusNext \/ BreakerNext

Fairness ==
    /\ WF_vars(BusNext /\ Notice)
    /\ WF_vars(BusNext /\ Subscribe)
    /\ WF_vars(BusNext /\ Flush)
    /\ WF_vars(BusNext /\ Deliver)
    /\ WF_vars(BreakerNext /\ RedisRecovers)
    /\ WF_vars(BreakerNext /\ Call)
    /\ WF_vars(BreakerNext /\ Cooldown)
    /\ WF_vars(BreakerNext /\ StartProbe)
    \* Every probe has a deadline, so it ends one way or the other.
    /\ WF_vars(BreakerNext /\ (ProbeAnswers \/ ProbeCallerGivesUp))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ db \in 1..MaxVersion
    /\ unpublished \subseteq 1..MaxVersion
    /\ sub \in {"down", "up", "broken"}
    /\ Len(ring) <= RingSize
    /\ gap \in BOOLEAN
    /\ l1 \in 0..MaxVersion
    /\ lost \in 0..MaxVersion
    /\ breaker \in {"closed", "open", "halfopen"}
    /\ streak \in 0..Threshold
    /\ probe \in {"none", "inflight", "abandoned"}

-----------------------------------------------------------------------------
\* Bus promises.

\* A message that never arrived cannot leave a stale entry behind once the node
\* believes it is coherent again: it flushed, or it still knows it has to.
NoSilentLoss ==
    (sub = "up" /\ ~gap) => (l1 = None \/ l1 >= lost)

\* The subscription always comes back, and the owed flush always happens.
AlwaysResubscribes == []<>(sub = "up" /\ ~gap)

\* With nothing in flight, the cache agrees with the database.
CoherentWhenQuiet ==
    (sub = "up" /\ ~gap /\ ring = <<>> /\ unpublished = {} /\ load = NoLoad)
        => (l1 = None \/ l1 = db)

\* Breaker promises.

AlwaysHalfOpens == (breaker = "open") ~> (breaker = "halfopen")

NeverStuckHalfOpen == (breaker = "halfopen") ~> (breaker # "halfopen")

\* Redis stays up after its last outage, so the breaker ends closed.
EventuallyCloses == []<>(breaker = "closed")
=============================================================================
