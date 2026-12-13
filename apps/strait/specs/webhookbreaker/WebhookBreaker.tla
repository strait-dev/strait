--------------------------- MODULE WebhookBreaker ---------------------------
(* The circuit breaker of one webhook endpoint: each node keeps its own state,
   and only the fact that it is open is shared. After the open period a node
   sends one probe, and the probe's outcome decides. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Nodes,
    Requests,       \* deliveries a node may have in flight at once
    Threshold,      \* failures in the window that open the breaker
    Failures,       \* how often the endpoint fails before it recovers for good
    Neutrals,       \* outcomes that say nothing: a 429, or no call made
    HalfOpen,       \* one probe after the open period, instead of closing
    ReleaseNeutral  \* a probe with a neutral outcome frees the probe slot

VARIABLES
    state,      \* per node: "closed", "open", "elapsed", "half"
    count,      \* per node: failures counted
    shared,     \* the shared open flag
    flying,     \* per node: requests in flight, a set of [id, probe]
    probing,    \* per node: the probe slot is taken
    failed,     \* endpoint failures so far
    neutral,    \* neutral outcomes so far
    next,       \* request ids
    burst       \* a node sent a second request after reopening before a verdict

vars == <<state, count, shared, flying, probing, failed, neutral, next, burst>>

Init ==
    /\ state = [n \in Nodes |-> "closed"]
    /\ count = [n \in Nodes |-> 0]
    /\ shared = FALSE
    /\ flying = [n \in Nodes |-> {}]
    /\ probing = [n \in Nodes |-> FALSE]
    /\ failed = 0
    /\ neutral = 0
    /\ next = 0
    /\ burst = FALSE

Down == failed < Failures

MaxId == Failures + Neutrals + 3

Fresh(n) ==
    CHOOSE i \in 1..MaxId : \A r \in flying[n] : r.id # i

\* breaker.Sync: learn that another node opened the breaker.
Sync(n) ==
    /\ shared
    /\ state[n] = "closed"
    /\ state' = [state EXCEPT ![n] = "open"]
    /\ UNCHANGED <<count, shared, flying, probing, failed, neutral, next, burst>>

OpenElapses(n) ==
    /\ state[n] = "open"
    /\ IF HalfOpen
       THEN /\ state' = [state EXCEPT ![n] = "half"]
            /\ probing' = [probing EXCEPT ![n] = FALSE]
       ELSE /\ state' = [state EXCEPT ![n] = "elapsed"]
            /\ UNCHANGED probing
    /\ count' = [count EXCEPT ![n] = 0]
    /\ UNCHANGED <<shared, flying, failed, neutral, next, burst>>

SharedExpires ==
    /\ shared
    /\ shared' = FALSE
    /\ UNCHANGED <<state, count, flying, probing, failed, neutral, next, burst>>

\* breaker.CanDeliver. "elapsed" is a breaker with no half-open state: it simply
\* closes, and every waiting delivery goes at once.
Send(n) ==
    /\ Cardinality(flying[n]) < Requests
    /\ \/ state[n] \in {"closed", "elapsed"}
       \/ state[n] = "half" /\ ~probing[n]
    /\ flying' = [flying EXCEPT ![n] = @ \cup
                     {[id |-> Fresh(n), probe |-> state[n] = "half"]}]
    /\ probing' = [probing EXCEPT ![n] = IF state[n] = "half" THEN TRUE ELSE @]
    /\ burst' = (burst \/ (state[n] = "elapsed" /\ flying[n] # {}))
    /\ UNCHANGED <<state, count, shared, failed, neutral, next>>

Fail(n, r) ==
    /\ Down
    /\ failed' = failed + 1
    /\ IF r.probe \/ (state[n] \in {"closed", "elapsed"} /\ count[n] + 1 >= Threshold)
       THEN /\ state' = [state EXCEPT ![n] = "open"]
            /\ count' = [count EXCEPT ![n] = 0]
            /\ shared' = TRUE
       ELSE /\ count' = [count EXCEPT ![n] =
                  IF state[n] \in {"closed", "elapsed"} THEN @ + 1 ELSE @]
            /\ UNCHANGED <<state, shared>>
    /\ probing' = [probing EXCEPT ![n] = IF r.probe THEN FALSE ELSE @]
    /\ UNCHANGED neutral

Succeed(n, r) ==
    /\ ~Down
    /\ state' = [state EXCEPT ![n] = "closed"]
    /\ count' = [count EXCEPT ![n] = 0]
    /\ shared' = IF state[n] = "closed" THEN shared ELSE FALSE
    /\ probing' = [probing EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<failed, neutral>>

Say(n, r) ==
    /\ neutral < Neutrals
    /\ neutral' = neutral + 1
    /\ probing' = [probing EXCEPT ![n] = IF r.probe /\ ReleaseNeutral THEN FALSE ELSE @]
    /\ UNCHANGED <<state, count, shared, failed>>

Answer(n) ==
    \E r \in flying[n] :
        /\ Fail(n, r) \/ Succeed(n, r) \/ Say(n, r)
        /\ flying' = [flying EXCEPT ![n] = @ \ {r}]
        /\ UNCHANGED <<next, burst>>

Nexts ==
    \/ \E n \in Nodes : Sync(n) \/ OpenElapses(n) \/ Send(n) \/ Answer(n)
    \/ SharedExpires

Fairness ==
    /\ \A n \in Nodes : WF_vars(OpenElapses(n)) /\ SF_vars(Send(n)) /\ WF_vars(Answer(n))
    /\ WF_vars(SharedExpires)

Spec == Init /\ [][Nexts]_vars /\ Fairness

TypeOK ==
    /\ state \in [Nodes -> {"closed", "open", "elapsed", "half"}]
    /\ shared \in BOOLEAN

\* A node probing a recovering endpoint has one probe out at a time.
OneProbe == \A n \in Nodes : Cardinality({r \in flying[n] : r.probe}) <= 1

\* Reopening does not release every waiting delivery at once.
NoBurstOnReopen == ~burst

\* A recovered endpoint is used again.
ClosesAfterRecovery == <>[](\A n \in Nodes : state[n] = "closed")
=============================================================================
