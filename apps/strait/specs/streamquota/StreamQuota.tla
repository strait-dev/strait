---- MODULE StreamQuota ----
(***************************************************************************)
(* The worker streams of one project against two limits at once: streams   *)
(* of the project and streams of the API key. A slot is an entry in two    *)
(* Redis sets and ends when nothing renews it. Redis can stop answering,   *)
(* and a gateway can die without giving its slots back. A stream waits in  *)
(* a line of its gateway and is asked for in a call that carries many, so  *)
(* it can be gone before the answer is there.                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Streams,       \* streams that may open
  KeyOne,        \* the streams of the first API key; the others use a second
  ProjectLimit,
  KeyLimit,
  Atomic,        \* both limits are checked and both slots taken in one script
  CloseOnOutage, \* a stream ends when its slot lapses while Redis is away
  ReturnAfterAnswer \* the slot of a stream that left is given back after the answer

ASSUME KeyOne \subseteq Streams
ASSUME Atomic \in BOOLEAN /\ CloseOnOutage \in BOOLEAN /\ ReturnAfterAnswer \in BOOLEAN

VARIABLES
  up,         \* Redis answers
  inProject,  \* streams with an entry in the project's set
  inKey,      \* streams with an entry in their key's set
  stream,     \* where each stream is, see States
  wasDown,    \* Redis has been away at least once
  cut,        \* an outage alone closed a stream
  missed      \* a gateway died with a slot, an answer was lost, or Redis was away for a return

vars == <<up, inProject, inKey, stream, wasDown, cut, missed>>

States == {
  "new",       \* in the line of its gateway
  "checked",   \* passed the check, not yet added
  "asked",     \* in the call that is under way
  "left",      \* gone while its call is under way
  "returning", \* gone, and its slot is still to be given back
  "open",
  "closed"}

SameKey(s) == IF s \in KeyOne THEN KeyOne ELSE Streams \ KeyOne

Init ==
  /\ up = TRUE
  /\ inProject = {}
  /\ inKey = {}
  /\ stream = [s \in Streams |-> "new"]
  /\ wasDown = FALSE
  /\ cut = FALSE
  /\ missed = FALSE

\* An entry the stream already has is renewed and takes no room.
Room(s) ==
  /\ s \in inProject \/ Cardinality(inProject) < ProjectLimit
  /\ s \in inKey \/ Cardinality(inKey \cap SameKey(s)) < KeyLimit

Take(s) ==
  /\ inProject' = inProject \cup {s}
  /\ inKey' = inKey \cup {s}

\* The call that carries the stream leaves the gateway.
Ask(s) ==
  /\ Atomic
  /\ stream[s] = "new"
  /\ stream' = [stream EXCEPT ![s] = "asked"]
  /\ UNCHANGED <<up, inProject, inKey, wasDown, cut, missed>>

\* Redis runs the script for one stream of the call. The streams of a call are
\* admitted one by one, so other gateways may come between them here.
Reserve(s) ==
  /\ stream[s] \in {"asked", "left"}
  /\ up
  /\ LET gone == stream[s] = "left" IN
     IF Room(s)
     THEN /\ Take(s)
          /\ stream' = [stream EXCEPT ![s] =
               IF ~gone THEN "open" ELSE IF ReturnAfterAnswer THEN "returning" ELSE "closed"]
     ELSE stream' = [stream EXCEPT ![s] = "closed"] /\ UNCHANGED <<inProject, inKey>>
  /\ UNCHANGED <<up, wasDown, cut, missed>>

\* Redis does not answer the call. Nobody waits for it any longer, and no slot
\* was taken.
Unanswered(s) ==
  /\ stream[s] \in {"asked", "left"}
  /\ ~up
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ UNCHANGED <<up, inProject, inKey, wasDown, cut, missed>>

\* Redis runs the script and its answer is lost on the way back. The gateway
\* refuses the stream, and the slot stays until it lapses.
AnswerLost(s) ==
  /\ stream[s] \in {"asked", "left"}
  /\ up
  /\ Room(s)
  /\ Take(s)
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ missed' = TRUE
  /\ UNCHANGED <<up, wasDown, cut>>

\* The worker goes away before it has an answer. In the line it leaves nothing
\* behind. In a call under way its slot may be taken after it left, so giving
\* the slot back at once can come too early.
Leave(s) ==
  /\ stream[s] \in {"new", "asked"}
  /\ stream' = [stream EXCEPT ![s] = IF stream[s] = "new" THEN "closed" ELSE "left"]
  /\ IF ~ReturnAfterAnswer /\ up
     THEN inProject' = inProject \ {s} /\ inKey' = inKey \ {s}
     ELSE UNCHANGED <<inProject, inKey>>
  /\ UNCHANGED <<up, wasDown, cut, missed>>

\* The next call of the gateway gives back the slot of a stream that left.
GiveBack(s) ==
  /\ stream[s] = "returning"
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ inProject' = IF up THEN inProject \ {s} ELSE inProject
  /\ inKey' = IF up THEN inKey \ {s} ELSE inKey
  /\ missed' = (missed \/ ~up)
  /\ UNCHANGED <<up, wasDown, cut>>

\* The check and the write as two calls.
Check(s) ==
  /\ ~Atomic
  /\ stream[s] = "new"
  /\ up
  /\ stream' = [stream EXCEPT ![s] = IF Room(s) THEN "checked" ELSE "closed"]
  /\ UNCHANGED <<up, inProject, inKey, wasDown, cut, missed>>

Add(s) ==
  /\ stream[s] = "checked"
  /\ up
  /\ Take(s)
  /\ stream' = [stream EXCEPT ![s] = "open"]
  /\ UNCHANGED <<up, wasDown, cut, missed>>

\* A renewal that Redis answers: the slot is extended, taken again when it had
\* lapsed, or refused because others filled the limit.
Renew(s) ==
  /\ stream[s] = "open"
  /\ up
  /\ IF Room(s)
     THEN Take(s) /\ UNCHANGED stream
     ELSE stream' = [stream EXCEPT ![s] = "closed"] /\ UNCHANGED <<inProject, inKey>>
  /\ UNCHANGED <<up, wasDown, cut, missed>>

\* The stream ends and its gateway gives the slot back, which Redis may miss.
Release(s) ==
  /\ stream[s] = "open"
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ inProject' = IF up THEN inProject \ {s} ELSE inProject
  /\ inKey' = IF up THEN inKey \ {s} ELSE inKey
  /\ missed' = (missed \/ ~up)
  /\ UNCHANGED <<up, wasDown, cut>>

\* The gateway dies. The slot stays until it lapses.
Crash(s) ==
  /\ stream[s] = "open"
  /\ stream' = [stream EXCEPT ![s] = "closed"]
  /\ missed' = TRUE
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
  /\ UNCHANGED <<up, wasDown, missed>>

Outage ==
  /\ up' = ~up
  /\ wasDown' = TRUE
  /\ UNCHANGED <<inProject, inKey, stream, cut, missed>>

Next ==
  \/ Outage
  \/ \E s \in Streams:
       \/ Ask(s) \/ Reserve(s) \/ Unanswered(s) \/ AnswerLost(s) \/ Leave(s) \/ GiveBack(s)
       \/ Check(s) \/ Add(s)
       \/ Renew(s) \/ Release(s) \/ Crash(s) \/ Lapse(s)

Spec == Init /\ [][Next]_vars

Open == {s \in Streams : stream[s] = "open"}

TypeOK ==
  /\ up \in BOOLEAN
  /\ inProject \subseteq Streams
  /\ inKey \subseteq Streams
  /\ stream \in [Streams -> States]
  /\ wasDown \in BOOLEAN
  /\ cut \in BOOLEAN
  /\ missed \in BOOLEAN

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

\* A stream that is gone holds no slot: it never had one, or it gave it back.
\* Only a gateway that died, a lost answer and a return Redis missed leave one to
\* its lease.
GoneHoldsNoSlot ==
  ~missed => \A s \in Streams : stream[s] = "closed" => s \notin inProject
====
