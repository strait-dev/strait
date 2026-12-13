---- MODULE StreamQuota ----
(***************************************************************************)
(* The worker streams of one project against two limits at once: streams   *)
(* of the project and streams of the API key. A slot is an entry in two    *)
(* Redis sets and ends when nothing renews it. Redis can stop answering,   *)
(* and a gateway can die without giving its slots back.                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Streams,       \* streams that may open
  KeyOne,        \* the streams of the first API key; the others use a second
  ProjectLimit,
  KeyLimit,
  Atomic,        \* both limits are checked and both slots taken in one script
  CloseOnOutage  \* a stream ends when its slot lapses while Redis is away

ASSUME KeyOne \subseteq Streams
ASSUME Atomic \in BOOLEAN /\ CloseOnOutage \in BOOLEAN

VARIABLES
  up,         \* Redis answers
  inProject,  \* streams with an entry in the project's set
  inKey,      \* streams with an entry in their key's set
  stream,     \* "new", "checked" (passed the check, not yet added), "open" or "closed"
  wasDown,    \* Redis has been away at least once
  cut         \* an outage alone closed a stream

vars == <<up, inProject, inKey, stream, wasDown, cut>>

SameKey(s) == IF s \in KeyOne THEN KeyOne ELSE Streams \ KeyOne

Init ==
  /\ up = TRUE
  /\ inProject = {}
  /\ inKey = {}
  /\ stream = [s \in Streams |-> "new"]
  /\ wasDown = FALSE
  /\ cut = FALSE

\* An entry the stream already has is renewed and takes no room.
Room(s) ==
  /\ s \in inProject \/ Cardinality(inProject) < ProjectLimit
  /\ s \in inKey \/ Cardinality(inKey \cap SameKey(s)) < KeyLimit

Take(s) ==
  /\ inProject' = inProject \cup {s}
  /\ inKey' = inKey \cup {s}

Reserve(s) ==
  /\ Atomic
  /\ stream[s] = "new"
  /\ up
  /\ IF Room(s)
     THEN Take(s) /\ stream' = [stream EXCEPT ![s] = "open"]
     ELSE stream' = [stream EXCEPT ![s] = "closed"] /\ UNCHANGED <<inProject, inKey>>
  /\ UNCHANGED <<up, wasDown, cut>>

\* The check and the write as two calls.
Check(s) ==
  /\ ~Atomic
  /\ stream[s] = "new"
  /\ up
  /\ stream' = [stream EXCEPT ![s] = IF Room(s) THEN "checked" ELSE "closed"]
  /\ UNCHANGED <<up, inProject, inKey, wasDown, cut>>

Add(s) ==
  /\ stream[s] = "checked"
  /\ up
  /\ Take(s)
  /\ stream' = [stream EXCEPT ![s] = "open"]
  /\ UNCHANGED <<up, wasDown, cut>>

\* A renewal that Redis answers: the slot is extended, taken again when it had
\* lapsed, or refused because others filled the limit.
Renew(s) ==
  /\ stream[s] = "open"
  /\ up
  /\ IF Room(s)
     THEN Take(s) /\ UNCHANGED stream
     ELSE stream' = [stream EXCEPT ![s] = "closed"] /\ UNCHANGED <<inProject, inKey>>
  /\ UNCHANGED <<up, wasDown, cut>>

\* The stream ends and its gateway gives the slot back, which Redis may miss.
Release(s) ==
  /\ stream[s] = "open"
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ inProject' = IF up THEN inProject \ {s} ELSE inProject
  /\ inKey' = IF up THEN inKey \ {s} ELSE inKey
  /\ UNCHANGED <<up, wasDown, cut>>

\* The gateway dies. The slot stays until it lapses.
Crash(s) ==
  /\ stream[s] = "open"
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ UNCHANGED <<up, inProject, inKey, wasDown, cut>>

\* The lease runs out: nobody renews a closed stream, and nobody can renew an
\* open one while Redis is away.
Lapse(s) ==
  /\ s \in inProject
  /\ stream[s] = "closed" \/ ~up
  /\ inProject' = inProject \ {s}
  /\ inKey' = inKey \ {s}
  /\ IF CloseOnOutage /\ stream[s] = "open"
     THEN stream' = [stream EXCEPT ![s] = "closed"] /\ cut' = TRUE
     ELSE UNCHANGED <<stream, cut>>
  /\ UNCHANGED <<up, wasDown>>

Outage ==
  /\ up' = ~up
  /\ wasDown' = TRUE
  /\ UNCHANGED <<inProject, inKey, stream, cut>>

Next ==
  \/ Outage
  \/ \E s \in Streams:
       Reserve(s) \/ Check(s) \/ Add(s) \/ Renew(s) \/ Release(s) \/ Crash(s) \/ Lapse(s)

Spec == Init /\ [][Next]_vars

Open == {s \in Streams : stream[s] = "open"}

TypeOK ==
  /\ up \in BOOLEAN
  /\ inProject \subseteq Streams
  /\ inKey \subseteq Streams
  /\ stream \in [Streams -> {"new", "checked", "open", "closed"}]
  /\ wasDown \in BOOLEAN
  /\ cut \in BOOLEAN

\* No order of connects, renewals and lapses fills a set past its limit.
SlotsWithinLimits ==
  /\ Cardinality(inProject) <= ProjectLimit
  /\ Cardinality(inKey \cap KeyOne) <= KeyLimit
  /\ Cardinality(inKey \ KeyOne) <= KeyLimit

\* A slot is in both sets or in neither, so a refusal by one limit leaves
\* nothing behind in the other.
SetsAgree == inProject = inKey

\* While Redis has always answered, every open stream holds a slot, so the
\* open streams are within both limits too.
OpenHoldsASlot == ~wasDown => Open \subseteq inProject

\* An outage by itself ends no stream.
OutageClosesNoStream == ~cut
====
