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
  FencedAbandon  \* giving a replacement up leaves a finished one alone

VARIABLES
  up,         \* the database answers
  faults,     \* faults so far
  approval,   \* "waiting", "approved"
  approvalOwed, approvalEvent,
  approver,   \* "idle", "owes" (decided, its event not written), "done", "dead"
  keys,       \* new keys stored and not revoked
  pending,    \* the old key's pending_replacement_id, or NoKey
  official,   \* the old key's replaced_by_key_id, or NoKey
  events,     \* new keys an audit event names
  pass        \* what each pass does next

rotation == <<keys, pending, official, events, pass>>
approving == <<approval, approvalOwed, approvalEvent, approver>>
vars == <<up, faults, approval, approvalOwed, approvalEvent, approver, keys, pending, official, events, pass>>

NoKey == "none"
Phases == {"idle", "started", "delivered", "owes", "abandon", "over"}

TypeOK ==
  /\ up \in BOOLEAN
  /\ faults \in 0..MaxFaults
  /\ approval \in {"waiting", "approved"}
  /\ approvalOwed \in BOOLEAN /\ approvalEvent \in BOOLEAN
  /\ approver \in {"idle", "owes", "done", "dead"}
  /\ keys \subseteq Passes
  /\ pending \in Passes \cup {NoKey}
  /\ official \in Passes \cup {NoKey}
  /\ events \subseteq Passes
  /\ pass \in [Passes -> Phases]

Init ==
  /\ up = TRUE /\ faults = 0
  /\ approval = "waiting" /\ approvalOwed = FALSE /\ approvalEvent = FALSE /\ approver = "idle"
  /\ keys = {} /\ pending = NoKey /\ official = NoKey /\ events = {}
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
  /\ pass' = [pass EXCEPT ![p] = "abandon"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

CanFinish(p) == official = NoKey /\ pending = p /\ p \in keys

Mark(p) ==
  /\ official' = p
  /\ pending' = NoKey
  /\ events' = IF Atomic THEN events \cup {p} ELSE events

Finish(p) ==
  /\ up /\ pass[p] = "delivered" /\ CanFinish(p)
  /\ Mark(p)
  /\ pass' = [pass EXCEPT ![p] = IF Atomic THEN "over" ELSE "owes"]
  /\ UNCHANGED <<up, faults, approving, keys>>

\* The commit took, and its answer was lost: the pass thinks that it failed.
FinishAnswerLost(p) ==
  /\ up /\ pass[p] = "delivered" /\ CanFinish(p) /\ Fault
  /\ Mark(p)
  /\ pass' = [pass EXCEPT ![p] = "abandon"]
  /\ UNCHANGED <<up, approving, keys>>

\* The database is away or refuses the event, or another pass took the rotation over.
FinishFails(p) ==
  /\ pass[p] = "delivered"
  /\ ~up \/ ~CanFinish(p)
  /\ pass' = [pass EXCEPT ![p] = "abandon"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official, events>>

\* Only without Atomic: the event is a second commit, tried once.
WriteRotationEvent(p) ==
  /\ pass[p] = "owes"
  /\ events' = IF up THEN events \cup {p} ELSE events
  /\ pass' = [pass EXCEPT ![p] = "over"]
  /\ UNCHANGED <<up, faults, approving, keys, pending, official>>

\* One try: without an answer the key stays for the next Start.
Abandon(p) ==
  /\ pass[p] = "abandon"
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
       \/ FinishFails(p) \/ WriteRotationEvent(p) \/ Abandon(p) \/ Dies(p)

Spec == Init /\ [][Next]_vars

\* A step is never approved without its event, unless the second commit is still to come.
NoApprovalWithoutEvent == approval = "approved" => approvalEvent \/ approvalOwed

\* An old key is never marked as replaced without the event that says so.
NoMarkWithoutEvent == official # NoKey => official \in events \/ pass[official] = "owes"

\* An event is about a rotation that happened.
NoEventWithoutMark == events \subseteq {official}

NeverTwoNewKeys == Cardinality(keys) <= 1

\* The replacement the old key names is one that works.
TheReplacementWorks == official # NoKey => official \in keys

=================================================================================
