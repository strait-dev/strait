---------------------------- MODULE WebhookReview ----------------------------
(* A delivery to a URL nobody approved is written without a due time, so no claim
   finds it. The approval of the URL gives every such delivery a due time. A delivery
   that is written while the URL is approved must not stay behind. *)
EXTENDS Naturals

CONSTANTS
    Writers,    \* transactions that each write one delivery to the URL
    Mutation    \* what is broken, or "none"

VARIABLES
    approved,   \* the approval, as committed
    wstep,      \* per writer: "look", "lock", "check", "commit", "done", "gone"
    row,        \* per writer: what it wrote, "none", "due" or "held"
    astep,      \* the approval: "start", "lock", "approve", "commit", "done"
    released,   \* rows the approval gave a due time and has not committed yet
    shared,     \* writers that hold the project's lock
    exclusive,  \* the approval holds it
    early       \* a row was made due before the approval was committed

vars == <<approved, wstep, row, astep, released, shared, exclusive, early>>

Init ==
    /\ approved = FALSE
    /\ wstep = [w \in Writers |-> "look"]
    /\ row = [w \in Writers |-> "none"]
    /\ astep = "start"
    /\ released = {}
    /\ shared = {}
    /\ exclusive = FALSE
    /\ early = FALSE

\* Each step reads what is committed when it starts (READ COMMITTED, a volatile function).
Look(w) ==
    /\ wstep[w] = "look"
    /\ IF approved
       THEN /\ row' = [row EXCEPT ![w] = "due"]
            /\ wstep' = [wstep EXCEPT ![w] = "commit"]
       ELSE /\ row' = [row EXCEPT ![w] = "held"]
            /\ wstep' = [wstep EXCEPT ![w] = IF Mutation = "no lock" THEN "commit" ELSE "lock"]
    /\ UNCHANGED <<approved, astep, released, shared, exclusive, early>>

LockShared(w) ==
    /\ wstep[w] = "lock" /\ ~exclusive
    /\ shared' = shared \cup {w}
    /\ wstep' = [wstep EXCEPT ![w] = IF Mutation = "no second look" THEN "commit" ELSE "check"]
    /\ UNCHANGED <<approved, row, astep, released, exclusive, early>>

Check(w) ==
    /\ wstep[w] = "check"
    /\ row' = [row EXCEPT ![w] = IF approved THEN "due" ELSE "held"]
    /\ wstep' = [wstep EXCEPT ![w] = "commit"]
    /\ UNCHANGED <<approved, astep, released, shared, exclusive, early>>

Commit(w) ==
    /\ wstep[w] = "commit"
    /\ wstep' = [wstep EXCEPT ![w] = "done"]
    /\ shared' = shared \ {w}
    /\ early' = (early \/ (row[w] = "due" /\ ~approved))
    /\ UNCHANGED <<approved, row, astep, released, exclusive>>

\* The transaction fails, or its process dies.
Abort(w) ==
    /\ wstep[w] \in {"lock", "check", "commit"}
    /\ wstep' = [wstep EXCEPT ![w] = "gone"]
    /\ row' = [row EXCEPT ![w] = "none"]
    /\ shared' = shared \ {w}
    /\ UNCHANGED <<approved, astep, released, exclusive, early>>

Held == {w \in Writers : wstep[w] = "done" /\ row[w] = "held"}

\* The long pass over the backlog runs before the lock, so no writer waits for it.
FirstPass ==
    /\ astep = "start"
    /\ released' = Held
    /\ astep' = IF Mutation = "no lock" THEN "approve" ELSE "lock"
    /\ UNCHANGED <<approved, wstep, row, shared, exclusive, early>>

LockExclusive ==
    /\ astep = "lock" /\ shared = {}
    /\ exclusive' = TRUE
    /\ astep' = "approve"
    /\ UNCHANGED <<approved, wstep, row, released, shared, early>>

SecondPass ==
    /\ astep = "approve"
    /\ released' = IF Mutation = "one pass" THEN released ELSE released \cup Held
    /\ astep' = "commit"
    /\ UNCHANGED <<approved, wstep, row, shared, exclusive, early>>

CommitApproval ==
    /\ astep = "commit"
    /\ approved' = TRUE
    /\ row' = [w \in Writers |-> IF w \in released THEN "due" ELSE row[w]]
    /\ released' = {}
    /\ exclusive' = FALSE
    /\ astep' = "done"
    /\ UNCHANGED <<wstep, shared, early>>

\* The request fails and the admin asks again.
AbortApproval ==
    /\ astep \in {"lock", "approve", "commit"}
    /\ released' = {}
    /\ exclusive' = FALSE
    /\ astep' = "start"
    /\ UNCHANGED <<approved, wstep, row, shared, early>>

Next ==
    \/ \E w \in Writers : Look(w)
    \/ \E w \in Writers : LockShared(w)
    \/ \E w \in Writers : Check(w)
    \/ \E w \in Writers : Commit(w)
    \/ \E w \in Writers : Abort(w)
    \/ FirstPass
    \/ LockExclusive
    \/ SecondPass
    \/ CommitApproval
    \/ AbortApproval

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A w \in Writers : WF_vars(Look(w)) /\ WF_vars(LockShared(w)) /\ WF_vars(Check(w)) /\ WF_vars(Commit(w))
    /\ WF_vars(FirstPass) /\ SF_vars(LockExclusive) /\ SF_vars(SecondPass) /\ SF_vars(CommitApproval)

TypeOK ==
    /\ wstep \in [Writers -> {"look", "lock", "check", "commit", "done", "gone"}]
    /\ row \in [Writers -> {"none", "due", "held"}]
    /\ astep \in {"start", "lock", "approve", "commit", "done"}
    /\ shared \subseteq Writers

\* No delivery is claimable before its URL is approved.
NothingLeavesEarly == ~early

\* Once the approval is committed, a delivery that is written is not left waiting.
NothingStaysHeld == astep = "done" => Held = {}

EveryDeliveryIsDue == <>(\A w \in Writers : wstep[w] = "gone" \/ (wstep[w] = "done" /\ row[w] = "due"))
=============================================================================
