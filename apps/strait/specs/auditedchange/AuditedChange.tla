------------------------------ MODULE AuditedChange ------------------------------
\* Changes that must never be stored without their audit event: the approval of a
\* workflow step, and the automatic rotation of one API key by passes that may die,
\* lose the database or the answer of a commit, and overlap.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Passes,        \* rotation passes; each makes one new key
  MaxFaults,     \* bound on outages, crashes and lost answers
  Atomic,        \* a change and its audit event commit together
  RevokesLeft,   \* a rotation revokes the unfinished replacement it finds
  FencedAbandon, \* giving a replacement up leaves a finished one alone
  Retries        \* a finish that nobody answered is tried again for a while

VARIABLES
  up,         \* the database answers
  faults,     \* faults so far
  approval,   \* "waiting", "approved"
  approvalOwed, approvalEvent,
  approver,   \* "idle", "owes" (decided, its event not written), "done", "dead"
  keys,       \* new keys stored and not revoked
  pending,    \* the old key's pending_replacement_id, or NoKey
  official,   \* the old key's replaced_by_key_id, or NoKey
  events,     \* per new key, the audit events that name it
  pass        \* what each pass does next

rotation == <<keys, pending, official, events, pass>>
approving == <<approval, approvalOwed, approvalEvent, approver>>
vars == <<up, faults, approval, approvalOwed, approvalEvent, approver, keys, pending, official, events, pass>>

NoKey == "none"
\* "undelivered": the webhook failed. The others have a delivered key: "retrying" got no answer of its
\* finish, "gaveUp" has no time left to try again, and "abandon" does not try again.
Phases == {"idle", "started", "undelivered", "delivered", "retrying", "gaveUp", "abandon", "owes", "over"}

TypeOK ==
  /\ up \in BOOLEAN
  /\ faults \in 0..MaxFaults
  /\ approval \in {"waiting", "approved"}
  /\ approvalOwed \in BOOLEAN /\ approvalEvent \in BOOLEAN
  /\ approver \in {"idle", "owes", "done", "dead"}
  /\ keys \subseteq Passes
  /\ pending \in Passes \cup {NoKey}
  /\ official \in Passes \cup {NoKey}
  /\ events \in [Passes -> 0..2]
  /\ pass \in [Passes -> Phases]

Init ==
  /\ up = TRUE /\ faults = 0
  /\ approval = "waiting" /\ approvalOwed = FALSE /\ approvalEvent = FALSE /\ approver = "idle"
  /\ keys = {} /\ pending = NoKey /\ official = NoKey /\ events = [p \in Passes |-> 0]
  /\ pass = [p \in Passes |-> "idle"]

Fault == faults < MaxFaults /\ faults' = faults + 1

Down == up /\ Fault /\ up' = FALSE /\ UNCHANGED <<approving, rotation>>
Recover == ~up /\ up' = TRUE /\ UNCHANGED <<faults, approving, rotation>>

\* ---- the approval ----

Approve ==
  /\ up /\ approver = "idle" /\ approval = "waiting"
  /\ approval' = "approved"
  /\ approvalEvent' = Atomic
  /\ approvalOwed' = ~Atomic
  /\ approver' = IF Atomic THEN "done" ELSE "owes"
  /\ UNCHANGED <<up, faults, rotation>>

\* Only without Atomic: the event is a second commit, tried once.
WriteApprovalEvent ==
  /\ approver = "owes"
  /\ approvalEvent' = up
  /\ approvalOwed' = FALSE
  /\ approver' = "done"
  /\ UNCHANGED <<up, faults, approval, rotation>>

ApproverDies ==
  /\ approver \in {"idle", "owes"} /\ Fault
  /\ approver' = "dead" /\ approvalOwed' = FALSE
  /\ UNCHANGED <<up, approval, approvalEvent, rotation>>

\* ---- the rotation; pass p makes key p ----

Start(p) ==
  /\ up /\ pass[p] = "idle" /\ official = NoKey
  /\ keys' = (IF RevokesLeft THEN keys \ {pending} ELSE keys) \cup {p}
  /\ pending' = p
  /\ pass' = [pass EXCEPT ![p] = "started"]
  /\ UNCHANGED <<up, faults, approving, official, events>>

Deliver(p) ==
  /\ pass[p] = "started"
  /\ pass' = [pass EXCEPT ![p] = "delivered"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

DeliveryFails(p) ==
  /\ pass[p] = "started"
  /\ pass' = [pass EXCEPT ![p] = "undelivered"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

CanFinish(p) == official = NoKey /\ pending = p /\ p \in keys

Mark(p) ==
  /\ official' = p
  /\ pending' = NoKey
  /\ events' = IF Atomic THEN [events EXCEPT ![p] = @ + 1] ELSE events

Tries(p) == pass[p] \in {"delivered", "retrying"}
Unanswered == IF Retries THEN "retrying" ELSE "abandon"

Finish(p) ==
  /\ up /\ Tries(p) /\ CanFinish(p)
  /\ Mark(p)
  /\ pass' = [pass EXCEPT ![p] = IF Atomic THEN "over" ELSE "owes"]
  /\ UNCHANGED <<up, faults, approving, keys>>

\* The commit took, and its answer was lost.
FinishAnswerLost(p) ==
  /\ up /\ Tries(p) /\ CanFinish(p) /\ Fault
  /\ Mark(p)
  /\ pass' = [pass EXCEPT ![p] = Unanswered]
  /\ UNCHANGED <<up, approving, keys>>

\* A later try meets its own rotation finished, and writes nothing.
FinishAgain(p) ==
  /\ up /\ Tries(p) /\ official = p
  /\ pass' = [pass EXCEPT ![p] = "over"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

\* The database is away, or another writer holds the chain of the project.
FinishUnanswered(p) ==
  /\ Tries(p) /\ (IF up THEN Fault ELSE UNCHANGED faults)
  /\ pass' = [pass EXCEPT ![p] = Unanswered]
  /\ UNCHANGED <<up, approving, keys, pending, official, events>>

WindowEnds(p) ==
  /\ pass[p] = "retrying"
  /\ pass' = [pass EXCEPT ![p] = "gaveUp"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

\* Another pass took the rotation over.
FinishRefused(p) ==
  /\ up /\ Tries(p) /\ ~CanFinish(p) /\ official # p
  /\ pass' = [pass EXCEPT ![p] = "abandon"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

\* Only without Atomic: the event is a second commit, tried once.
WriteRotationEvent(p) ==
  /\ pass[p] = "owes"
  /\ events' = IF up THEN [events EXCEPT ![p] = @ + 1] ELSE events
  /\ pass' = [pass EXCEPT ![p] = "over"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official>>

\* One try: without an answer the key stays for the next Start.
Abandon(p) ==
  /\ pass[p] \in {"undelivered", "abandon", "gaveUp"}
  /\ keys' = IF up /\ (FencedAbandon => pending = p) THEN keys \ {p} ELSE keys
  /\ pass' = [pass EXCEPT ![p] = "over"]
  /\ UNCHANGED <<up, faults, approving, pending, official, events>>

Dies(p) ==
  /\ pass[p] \notin {"idle", "over"} /\ Fault
  /\ pass' = [pass EXCEPT ![p] = "over"]
  /\ UNCHANGED <<up, approving, keys, pending, official, events>>

Next ==
  \/ Down \/ Recover
  \/ Approve \/ WriteApprovalEvent \/ ApproverDies
  \/ \E p \in Passes :
       \/ Start(p) \/ Deliver(p) \/ DeliveryFails(p) \/ Finish(p) \/ FinishAnswerLost(p)
       \/ FinishAgain(p) \/ FinishUnanswered(p) \/ WindowEnds(p) \/ FinishRefused(p) \/ WriteRotationEvent(p) \/ Abandon(p) \/ Dies(p)

Spec == Init /\ [][Next]_vars

\* A step is never approved without its event, unless the second commit is still to come.
NoApprovalWithoutEvent == approval = "approved" => approvalEvent \/ approvalOwed

\* An old key is never marked as replaced without the event that says so.
NoMarkWithoutEvent == official # NoKey => events[official] = 1 \/ pass[official] = "owes"

\* An event is about a rotation that happened, and is stored once.
NoEventWithoutMark == \A p \in Passes : events[p] = 0 \/ (official = p /\ events[p] = 1)

NeverTwoNewKeys == Cardinality(keys) <= 1

\* The replacement the old key names is one that works.
TheReplacementWorks == official # NoKey => official \in keys

\* The customer has a delivered key, so the pass revokes it only once the window is over.
DeliveredKeyGetsItsWindow ==
  [][\A p \in Passes : pass[p] = "abandon" /\ pass'[p] = "over" => keys' = keys]_vars

=================================================================================
