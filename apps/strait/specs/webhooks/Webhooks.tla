------------------------------ MODULE Webhooks ------------------------------
(* Webhook delivery rows claimed with a lease by several nodes. A node claims
   only what it can start: free slots, and free places in each endpoint host's
   bulkhead. Outcomes are written together, each one fenced on its claim. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    SlowRows,       \* rows for the slow host, oldest first, 1..SlowRows
    FastRows,       \* rows for another host, all newer than the slow ones
    Nodes,
    Slots,          \* deliveries one node runs at once
    PerHost,        \* of those, how many may go to one host
    Faults,         \* crashes, expired leases and failed attempts allowed
    SlowHangs,      \* the slow host never answers
    Bulkhead,       \* the claim leaves rows of a host with no free place
    FencedWrites,   \* an outcome applies only while the row has its claim
    Controls,       \* deliveries can be paused, wait for the approval of their URL, and be
                    \* canceled by the delete of their subscription
    Mutation        \* what is broken with Controls, or "none"

Rows == 1..(SlowRows + FastRows)
Slow(d) == d <= SlowRows
None == "none"
NoClaim == [node |-> None, gen |-> 0]

\* With Controls the slow rows belong to one subscription, whose URL is new and needs
\* an approval. The fast rows go to a URL that is approved.

VARIABLES
    status,     \* "pending", "delivered" or "canceled"
    claim,      \* NoClaim, or the claim token: [node, gen]
    gen,        \* claims made of each row
    held,       \* per node: deliveries in hand, [row, gen, result]
    received,   \* rows an endpoint accepted
    faults,
    undone,     \* a delivered row went back to pending
    pause,      \* the global pause: "off", "on", or "lifted" after its one use
    approved,   \* a project admin approved the URL of the slow rows
    deleted,    \* the subscription of the slow rows is deleted
    attempts,   \* attempts written on each row
    sends,      \* requests that left for each row
    wrong       \* reasons not to send that a claim did not respect

cvars == <<pause, approved, deleted, attempts, sends, wrong>>
vars == <<status, claim, gen, held, received, faults, undone, cvars>>

Init ==
    /\ status = [d \in Rows |-> "pending"]
    /\ claim = [d \in Rows |-> NoClaim]
    /\ gen = [d \in Rows |-> 0]
    /\ held = [n \in Nodes |-> {}]
    /\ received = {}
    /\ faults = 0
    /\ undone = FALSE
    /\ pause = "off" /\ approved = ~Controls /\ deleted = FALSE
    /\ attempts = [d \in Rows |-> 0] /\ sends = [d \in Rows |-> 0] /\ wrong = {}

\* Why a row must not be claimed now.
Against(d) ==
    (IF pause = "on" THEN {"on hold"} ELSE {})
    \cup (IF Slow(d) /\ ~approved THEN {"unapproved"} ELSE {})
    \cup (IF Slow(d) /\ deleted THEN {"deleted"} ELSE {})

\* The claim reads the pause and the approval in its own statement. It does not look
\* for deleted subscriptions: their rows are no longer pending.
SeenByClaim(d) ==
    Against(d) \cap (CASE Mutation \in {"claim ignores the pause", "pause costs an attempt"} -> {"unapproved"}
                       [] Mutation = "claim ignores the approval" -> {"on hold"}
                       [] OTHER -> {"on hold", "unapproved"})

InHost(n, d) == Cardinality({h \in held[n] : Slow(h.row) = Slow(d)})

Eligible(n) ==
    {d \in Rows :
        /\ status[d] = "pending"
        /\ claim[d] = NoClaim
        /\ SeenByClaim(d) = {}
        /\ Bulkhead => InHost(n, d) < PerHost}

Min(s) == CHOOSE x \in s : \A y \in s : x <= y

\* store.ClaimDueWebhookDeliveries: oldest first among what fits.
Claim(n) ==
    /\ Cardinality(held[n]) < Slots
    /\ Eligible(n) # {}
    /\ LET d == Min(Eligible(n))
           g == gen[d] + 1
       IN /\ g <= Faults + 1
          /\ gen' = [gen EXCEPT ![d] = g]
          /\ claim' = [claim EXCEPT ![d] = [node |-> n, gen |-> g]]
          /\ held' = [held EXCEPT ![n] = @ \cup {[row |-> d, gen |-> g, result |-> None, against |-> Against(d)]}]
    /\ UNCHANGED <<status, received, faults, undone, cvars>>

\* Mutation: the node finds the pause after the claim, and writes a failed attempt.
HandsBack(h) == Mutation = "pause costs an attempt" /\ "on hold" \in h.against

HandBack(n) ==
    \E h \in held[n] :
        /\ h.result = None /\ HandsBack(h)
        /\ held' = [held EXCEPT ![n] = (@ \ {h}) \cup {[h EXCEPT !.result = "failed"]}]
        /\ UNCHANGED <<status, claim, gen, received, faults, undone, cvars>>

\* webhook.DeliveryWorker.attemptDelivery.
Attempt(n) ==
    \E h \in held[n] :
        /\ h.result = None
        /\ ~(SlowHangs /\ Slow(h.row))
        /\ ~HandsBack(h)
        /\ sends' = IF Controls THEN [sends EXCEPT ![h.row] = @ + 1] ELSE sends
        /\ wrong' = wrong \cup h.against
        /\ \/ /\ received' = received \cup {h.row}
              /\ held' = [held EXCEPT ![n] = (@ \ {h}) \cup {[h EXCEPT !.result = "ok"]}]
              /\ UNCHANGED faults
           \/ /\ faults < Faults
              /\ faults' = faults + 1
              /\ held' = [held EXCEPT ![n] = (@ \ {h}) \cup {[h EXCEPT !.result = "failed"]}]
              /\ UNCHANGED received
        /\ UNCHANGED <<status, claim, gen, undone, pause, approved, deleted, attempts>>

Finished(n) == {h \in held[n] : h.result # None}

Applies(n, h) ==
    FencedWrites => claim[h.row] = [node |-> n, gen |-> h.gen]

\* store.UpdateClaimedWebhookDeliveries: one statement for every finished
\* delivery of the node.
Write(n) ==
    /\ Finished(n) # {}
    /\ LET apply == {h \in Finished(n) : Applies(n, h)}
           rows == {h.row : h \in apply}
           ok == {h.row : h \in {x \in apply : x.result = "ok"}}
           next == [d \in Rows |->
                      IF d \in ok THEN "delivered"
                      ELSE IF d \in rows THEN "pending"
                      ELSE status[d]]
       IN /\ status' = next
          /\ claim' = [d \in Rows |-> IF d \in rows THEN NoClaim ELSE claim[d]]
          /\ attempts' = [d \in Rows |-> IF Controls /\ d \in rows THEN attempts[d] + 1
                                         ELSE attempts[d]]
          /\ undone' = (undone \/ \E d \in Rows : status[d] = "delivered" /\ next[d] = "pending")
    /\ held' = [held EXCEPT ![n] = @ \ Finished(n)]
    /\ UNCHANGED <<gen, received, faults, pause, approved, deleted, sends, wrong>>

Crash(n) ==
    /\ held[n] # {}
    /\ faults < Faults
    /\ faults' = faults + 1
    /\ held' = [held EXCEPT ![n] = {}]
    /\ UNCHANGED <<status, claim, gen, received, undone, cvars>>

\* The lease runs out. Its holder may still be at work.
Expire(d) ==
    /\ claim[d] # NoClaim
    /\ IF \E h \in held[claim[d].node] : h.row = d /\ h.gen = claim[d].gen
       THEN /\ faults < Faults
            /\ faults' = faults + 1
       ELSE UNCHANGED faults
    /\ claim' = [claim EXCEPT ![d] = NoClaim]
    /\ UNCHANGED <<status, gen, held, received, undone, cvars>>

\* The operator pauses every delivery once, and lifts the pause.
Pause ==
    /\ Controls /\ pause = "off" /\ pause' = "on"
    /\ UNCHANGED <<status, claim, gen, held, received, faults, undone>>
    /\ UNCHANGED <<approved, deleted, attempts, sends, wrong>>

Lift ==
    /\ pause = "on" /\ pause' = "lifted"
    /\ UNCHANGED <<status, claim, gen, held, received, faults, undone>>
    /\ UNCHANGED <<approved, deleted, attempts, sends, wrong>>

\* A project admin approves the URL, or never does.
Approve ==
    /\ Controls /\ ~approved /\ approved' = TRUE
    /\ UNCHANGED <<status, claim, gen, held, received, faults, undone>>
    /\ UNCHANGED <<pause, deleted, attempts, sends, wrong>>

\* The subscription is deleted. The same transaction cancels its pending rows, those
\* under a claim too, and takes the claim off, so the outcome of a request that is in
\* flight changes nothing.
Delete ==
    /\ Controls /\ ~deleted /\ deleted' = TRUE
    /\ LET gone == {d \in Rows :
                      /\ Slow(d) /\ status[d] = "pending"
                      /\ Mutation # "delete leaves the rows"
                      /\ Mutation = "delete leaves claimed rows" => claim[d] = NoClaim}
       IN /\ status' = [d \in Rows |-> IF d \in gone THEN "canceled" ELSE status[d]]
          /\ claim' = [d \in Rows |-> IF d \in gone THEN NoClaim ELSE claim[d]]
    /\ UNCHANGED <<gen, held, received, faults, undone, pause, approved, attempts, sends, wrong>>

Next ==
    \/ \E n \in Nodes : Claim(n) \/ Attempt(n) \/ HandBack(n) \/ Write(n) \/ Crash(n)
    \/ \E d \in Rows : Expire(d)
    \/ Pause \/ Lift \/ Approve \/ Delete

Fairness ==
    /\ \A n \in Nodes : SF_vars(Claim(n)) /\ WF_vars(Attempt(n)) /\ WF_vars(Write(n))
    /\ \A d \in Rows : WF_vars(Expire(d))
    /\ WF_vars(Lift)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ status \in [Rows -> {"pending", "delivered", "canceled"}]
    /\ received \subseteq Rows

DeliveredWasReceived == \A d \in Rows : status[d] = "delivered" => d \in received

DeliveredStaysDelivered == ~undone

NeverOverTheBulkhead ==
    Bulkhead => \A n \in Nodes : \A d \in Rows : InHost(n, d) <= PerHost

FastEventuallyDelivered == <>(\A d \in Rows : ~Slow(d) => status[d] = "delivered")

\* A request leaves only for a row that was claimed while nothing spoke against it. One
\* claimed just before the pause or the delete can still leave after it.
PausedAreNotSent == "on hold" \notin wrong
UnapprovedAreNotSent == "unapproved" \notin wrong
DeletedAreNotSent == "deleted" \notin wrong

\* Waiting costs nothing: a row has no more attempts than requests that left for it.
AttemptsWereSent == \A d \in Rows : attempts[d] <= sends[d]

DeleteLeavesNothingPending == deleted => \A d \in Rows : Slow(d) => status[d] # "pending"

\* After the pause every row is delivered or canceled, or waits for an approval.
EveryRowSettles ==
    <>[](\A d \in Rows : status[d] # "pending" \/ (Slow(d) /\ ~approved))

AllEventuallyDelivered == <>(\A d \in Rows : status[d] = "delivered")
=============================================================================
