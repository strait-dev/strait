------------------------------ MODULE SinkOwed ------------------------------
(* How the outbox relay writes the rows of several sinks when one of them    *)
(* cannot take its rows. The event is published for every sink, and what a   *)
(* sink did not get is noted as owed in the same transaction. The relay      *)
(* passes run one at a time behind the fence (specs/outbox), so a pass and a *)
(* retry are one step each here: their transaction commits or leaves nothing.*)
(* See README.md for the function that each action stands for.               *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Sinks,
    MaxEvents,      \* events 1..MaxEvents, committed in this order
    Poisoned,       \* events whose row sink "a" can never write
    MaxTries,       \* counted tries before a row is given up on
    Probes,         \* failures in a row that mean the sink is down
    MaxOutages,
    MaxCrashes,     \* leaders lost: what the relay keeps in memory is gone
    Isolation,      \* "sink"; the mutation "event" holds the event back for every sink
    HoldBehind,     \* a later event of an object waits behind one that is owed
    NotedWithMark,  \* the note commits with the publication mark
    ClearedWithRows,\* the note goes in the transaction that writes the row
    NeedsProof,     \* a failed try counts only if the sink took a row since the last one
    TriedLast       \* a row that was tried waits behind those that were not

VARIABLES
    arrived,        \* events 1..arrived are committed
    published,
    rows,           \* rows of each event in each sink
    owed,           \* for each sink, the events it is owed, in the order they are tried
    tries,          \* counted tries
    proof,          \* the sink took a row since this one was last tried
    gaveUp,
    up,             \* the sink takes rows
    everDown,
    avoided,        \* in memory: the passes do not try this sink
    budget

vars == <<arrived, published, rows, owed, tries, proof, gaveUp, up, everDown, avoided, budget>>

Events == 1..MaxEvents
Poison == {"a"} \X Poisoned
Agg(s) == s % 2
Range(q) == {q[i] : i \in DOMAIN q}
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

RECURSIVE Sorted(_)
Sorted(S) == IF S = {} THEN <<>> ELSE <<Min(S)>> \o Sorted(S \ {Min(S)})

TypeOK ==
    /\ arrived \in 0..MaxEvents
    /\ published \subseteq 1..arrived
    /\ rows \in [Sinks -> [Events -> 0..2]]
    /\ \A k \in Sinks : /\ Range(owed[k]) \subseteq published
                        /\ Len(owed[k]) = Cardinality(Range(owed[k]))
                        /\ gaveUp[k] \subseteq published
    /\ tries \in [Sinks -> [Events -> 0..MaxTries]]
    /\ proof \in [Sinks -> [Events -> BOOLEAN]]
    /\ up \in [Sinks -> BOOLEAN] /\ everDown \in [Sinks -> BOOLEAN]
    /\ avoided \in [Sinks -> BOOLEAN]

Init ==
    /\ arrived = 0 /\ published = {}
    /\ rows = [k \in Sinks |-> [s \in Events |-> 0]]
    /\ owed = [k \in Sinks |-> <<>>]
    /\ tries = [k \in Sinks |-> [s \in Events |-> 0]]
    /\ proof = [k \in Sinks |-> [s \in Events |-> FALSE]]
    /\ gaveUp = [k \in Sinks |-> {}]
    /\ up = [k \in Sinks |-> TRUE] /\ everDown = [k \in Sinks |-> FALSE]
    /\ avoided = [k \in Sinks |-> FALSE]
    /\ budget = [outages |-> MaxOutages, crashes |-> MaxCrashes]

Arrive ==
    /\ arrived < MaxEvents /\ arrived' = arrived + 1
    /\ UNCHANGED <<published, rows, owed, tries, proof, gaveUp, up, everDown, avoided, budget>>

Fails(k, s) == ~up[k] \/ <<k, s>> \in Poison

\* Writing the events of q to sink k: all in one statement, and when that fails
\* one at a time in the order of q. An event behind one that failed is not tried.
\* Probes failures before the first success, or no success at all, mean that the
\* sink is down: nothing more is tried.
Try(k, q) ==
    LET tried == {i \in DOMAIN q : ~HoldBehind \/
                     ~\E j \in 1..(i - 1) : Agg(q[j]) = Agg(q[i]) /\ Fails(k, q[j])}
        bad == {i \in tried : Fails(k, q[i])}
        good == tried \ bad
        stop == bad # {} /\ (good = {} \/ Cardinality({i \in bad : i < Min(good)}) >= Probes)
        reached == {i \in bad : Cardinality({j \in bad : j < i}) < Probes}
    IN [wrote |-> IF stop THEN {} ELSE {q[i] : i \in good},
        failed |-> IF stop THEN {q[i] : i \in reached} ELSE {q[i] : i \in bad},
        down |-> stop]

Counts(k, s, r) == ~NeedsProof \/ r.wrote # {} \/ proof[k][s]
TriesAfter(k, r) ==
    [s \in Events |-> IF s \in r.failed /\ Counts(k, s, r) THEN tries[k][s] + 1 ELSE tries[k][s]]
Spent(k, r) == {s \in r.failed : TriesAfter(k, r)[s] >= MaxTries}
ProofAfter(k, r) ==
    [s \in Events |-> IF s \in r.failed THEN FALSE ELSE proof[k][s] \/ r.wrote # {}]
RowsAfter(k, r) ==
    [s \in Events |-> IF s \in r.wrote /\ rows[k][s] < 2 THEN rows[k][s] + 1 ELSE rows[k][s]]

Without(q, S) == SelectSeq(q, LAMBDA s : s \notin S)
Pending == (1..arrived) \ published

---------------------------------------------------------------------------
\* publishBatch. An event whose object is owed an earlier one joins it there, and
\* a sink that is avoided is owed everything.
PassTry(k) ==
    LET held == {s \in Pending : HoldBehind /\ \E u \in Range(owed[k]) : Agg(u) = Agg(s)}
    IN IF avoided[k] THEN [wrote |-> {}, failed |-> {}, down |-> TRUE]
       ELSE Try(k, Sorted(Pending \ held))

Pass ==
    /\ Isolation = "sink" /\ Pending # {}
    /\ LET r == [k \in Sinks |-> PassTry(k)]
           missed(k) == Pending \ r[k].wrote
       IN \E noted \in (IF NotedWithMark THEN {TRUE} ELSE BOOLEAN) :
            /\ published' = published \cup Pending
            /\ rows' = [k \in Sinks |-> RowsAfter(k, r[k])]
            /\ owed' = [k \in Sinks |->
                  IF noted THEN owed[k] \o Sorted(missed(k) \ r[k].failed) \o Sorted(r[k].failed \ Spent(k, r[k]))
                  ELSE owed[k]]
            /\ tries' = [k \in Sinks |-> TriesAfter(k, r[k])]
            /\ proof' = [k \in Sinks |-> ProofAfter(k, r[k])]
            /\ gaveUp' = [k \in Sinks |-> gaveUp[k] \cup Spent(k, r[k])]
            /\ avoided' = [k \in Sinks |-> r[k].down]
    /\ UNCHANGED <<arrived, up, everDown, budget>>

\* The mutation: a row that fails holds back the event for every sink.
PassByEvent ==
    /\ Isolation = "event" /\ Pending # {}
    /\ LET bad == {s \in Pending : \E k \in Sinks : Fails(k, s)}
           ok == {s \in Pending : ~\E u \in bad : u <= s /\ Agg(u) = Agg(s)}
       IN /\ ok # {}
          /\ published' = published \cup ok
          /\ rows' = [k \in Sinks |-> [s \in Events |-> IF s \in ok THEN 1 ELSE rows[k][s]]]
    /\ UNCHANGED <<arrived, owed, tries, proof, gaveUp, up, everDown, avoided, budget>>

\* retrySink: the first owed event of each object. With nothing owed it only ends
\* the avoidance.
Heads(k) ==
    LET first(s) == ~HoldBehind \/ ~\E u \in Range(owed[k]) : u < s /\ Agg(u) = Agg(s)
    IN SelectSeq(owed[k], first)

Retry(k) ==
    /\ owed[k] # <<>> \/ avoided[k]
    /\ LET q == IF TriedLast THEN Heads(k) ELSE Sorted(Range(Heads(k)))
           r == Try(k, q)
       IN \E cleared \in (IF ClearedWithRows THEN {TRUE} ELSE BOOLEAN) :
            /\ rows' = [rows EXCEPT ![k] = RowsAfter(k, r)]
            /\ owed' = [owed EXCEPT ![k] =
                  Without(@, (IF cleared THEN r.wrote ELSE {}) \cup r.failed)
                    \o SelectSeq(q, LAMBDA s : s \in r.failed \ Spent(k, r))]
            /\ tries' = [tries EXCEPT ![k] = TriesAfter(k, r)]
            /\ proof' = [proof EXCEPT ![k] = ProofAfter(k, r)]
            /\ gaveUp' = [gaveUp EXCEPT ![k] = @ \cup Spent(k, r)]
            /\ avoided' = [avoided EXCEPT ![k] = r.down]
    /\ UNCHANGED <<arrived, published, up, everDown, budget>>

---------------------------------------------------------------------------
Breaks(k) ==
    /\ up[k] /\ budget.outages > 0
    /\ up' = [up EXCEPT ![k] = FALSE] /\ everDown' = [everDown EXCEPT ![k] = TRUE]
    /\ budget' = [budget EXCEPT !.outages = @ - 1]
    /\ UNCHANGED <<arrived, published, rows, owed, tries, proof, gaveUp, avoided>>

Recovers(k) ==
    /\ ~up[k] /\ up' = [up EXCEPT ![k] = TRUE]
    /\ UNCHANGED <<arrived, published, rows, owed, tries, proof, gaveUp, everDown, avoided, budget>>

\* Another relay leads, and starts with nothing in memory.
Crash ==
    /\ budget.crashes > 0 /\ budget' = [budget EXCEPT !.crashes = @ - 1]
    /\ proof' = [k \in Sinks |-> [s \in Events |-> FALSE]]
    /\ avoided' = [k \in Sinks |-> FALSE]
    /\ UNCHANGED <<arrived, published, rows, owed, tries, gaveUp, up, everDown>>

Next ==
    \/ Arrive \/ Pass \/ PassByEvent \/ Crash
    \/ \E k \in Sinks : Retry(k) \/ Breaks(k) \/ Recovers(k)

\* A sink that broke may stay broken for ever.
Spec == Init /\ [][Next]_vars /\ WF_vars(Arrive) /\ WF_vars(Pass) /\ WF_vars(PassByEvent)
        /\ \A k \in Sinks : WF_vars(Retry(k))

---------------------------------------------------------------------------
\* An event is done for a sink once its row is there. Until then it is owed.
NothingLost ==
    \A k \in Sinks : \A s \in published :
        rows[k][s] > 0 \/ s \in Range(owed[k]) \/ s \in gaveUp[k]

\* A retry makes no second row, also in a sink that has no dedupe key (run_stats).
WrittenOnce == \A k \in Sinks : \A s \in Events : rows[k][s] <= 1

\* The rows of one object are written in the order of its events.
InOrder ==
    \A k \in Sinks : \A s \in Events : \A u \in 1..(s - 1) :
        (Agg(u) = Agg(s) /\ rows[k][s] > 0) => (rows[k][u] > 0 \/ u \in gaveUp[k])

\* A sink that always worked is owed nothing, whatever the others do.
OnlyTheBrokenSinkWaits ==
    \A k \in Sinks : (~everDown[k] /\ ~\E s \in Events : <<k, s>> \in Poison) => owed[k] = <<>>

\* An outage, however long, makes the relay give up on nothing.
OnlyPoisonGivenUp == \A k \in Sinks : \A s \in gaveUp[k] : <<k, s>> \in Poison

\* Every event reaches a sink that works in the end, also while another stays
\* broken. Only an event behind one that can never be written may wait, until the
\* relay gives up on that one.
BehindPoison(k, s) == \E u \in Range(owed[k]) : u <= s /\ Agg(u) = Agg(s) /\ <<k, u>> \in Poison
Reached(k) ==
    \A s \in Events : rows[k][s] > 0 \/ s \in gaveUp[k] \/ BehindPoison(k, s)
EverySinkIsServed == \A k \in Sinks : (<>[]up[k]) => <>[]Reached(k)

=============================================================================
