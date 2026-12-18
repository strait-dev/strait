-------------------------- MODULE EventSignature --------------------------
(* One signed event sent by several deliveries, which may overlap. A       *)
(* delivery takes the replay claim of the signature, starts the run of the *)
(* event and commits, or ends without committing: the commit fails or the  *)
(* process is killed.                                                      *)
EXTENDS Naturals, FiniteSets
CONSTANTS
  Deliveries,  \* requests that carry the same signature
  Sends,       \* how often one delivery may be sent
  Claim,       \* "tx" in the transaction of the event, "own" committed before it,
               \* "hook" committed before it and undone when the request rolls back
  Overlap      \* a delivery that meets an open claim is "again": told to send again,
               \* "refused": refused for good, "ignored": handled beside the other

VARIABLES
  claimed,     \* the claim is committed
  holder,      \* deliveries whose open transaction holds the claim
  state,       \* what each delivery was told, or that it is being handled
  sent,        \* how often each delivery was sent
  runs         \* runs the event started

vars == <<claimed, holder, state, sent, runs>>

States == {"idle", "handling", "accepted", "refused", "again"}

TypeOK ==
  /\ claimed \in BOOLEAN
  /\ holder \subseteq Deliveries
  /\ state \in [Deliveries -> States]
  /\ sent \in [Deliveries -> 0..Sends]
  /\ runs \in Nat

Init ==
  /\ claimed = FALSE
  /\ holder = {}
  /\ state = [d \in Deliveries |-> "idle"]
  /\ sent = [d \in Deliveries |-> 0]
  /\ runs = 0

Told(d, answer) == state' = [state EXCEPT ![d] = answer]

\* The signature is valid. The claim decides at once: no delivery waits for another.
Send(d) ==
  /\ state[d] \in {"idle", "again"}
  /\ sent[d] < Sends
  /\ sent' = [sent EXCEPT ![d] = @ + 1]
  /\ IF claimed THEN
       /\ Told(d, "refused")
       /\ UNCHANGED <<claimed, holder>>
     ELSE IF holder # {} /\ Overlap # "ignored" THEN
       /\ Told(d, IF Overlap = "again" THEN "again" ELSE "refused")
       /\ UNCHANGED <<claimed, holder>>
     ELSE
       /\ Told(d, "handling")
       /\ claimed' = (Claim # "tx")
       /\ holder' = IF Claim = "tx" THEN holder \cup {d} ELSE holder
  /\ UNCHANGED runs

Commit(d) ==
  /\ state[d] = "handling"
  /\ Told(d, "accepted")
  /\ claimed' = TRUE
  /\ holder' = holder \ {d}
  /\ runs' = runs + 1
  /\ UNCHANGED sent

\* The target did not take the event. The event is stored, the claim is released in the same
\* transaction and the sender is asked to send again.
TargetFails(d) ==
  /\ state[d] = "handling"
  /\ Told(d, "again")
  /\ claimed' = FALSE
  /\ holder' = holder \ {d}
  /\ UNCHANGED <<sent, runs>>

\* The transaction rolls back after the handler answered.
CommitFails(d) ==
  /\ state[d] = "handling"
  /\ Told(d, "again")
  /\ claimed' = (claimed /\ Claim # "hook")
  /\ holder' = holder \ {d}
  /\ UNCHANGED <<sent, runs>>

\* The process dies: the database rolls back, and no hook runs.
Killed(d) ==
  /\ state[d] = "handling"
  /\ Told(d, "again")
  /\ holder' = holder \ {d}
  /\ UNCHANGED <<claimed, sent, runs>>

Next == \E d \in Deliveries :
  Send(d) \/ Commit(d) \/ TargetFails(d) \/ CommitFails(d) \/ Killed(d)

Spec == Init /\ [][Next]_vars

\* A delivery is refused as a replay only when the event started its run.
RefusedOnlyAfterSuccess == (\E d \in Deliveries : state[d] = "refused") => runs > 0

\* However many deliveries carry the signature, the event starts one run.
OneRun == runs <= 1

\* Once the event started its run, the claim stands.
ClaimOutlivesSuccess == runs > 0 => claimed
=============================================================================
