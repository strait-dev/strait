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
    FencedWrites    \* an outcome applies only while the row has its claim

Rows == 1..(SlowRows + FastRows)
Slow(d) == d <= SlowRows
None == "none"
NoClaim == [node |-> None, gen |-> 0]

VARIABLES
    status,     \* "pending" or "delivered"
    claim,      \* NoClaim, or the claim token: [node, gen]
    gen,        \* claims made of each row
    held,       \* per node: deliveries in hand, [row, gen, result]
    received,   \* rows an endpoint accepted
    faults,
    undone      \* a delivered row went back to pending

vars == <<status, claim, gen, held, received, faults, undone>>

Init ==
    /\ status = [d \in Rows |-> "pending"]
    /\ claim = [d \in Rows |-> NoClaim]
    /\ gen = [d \in Rows |-> 0]
    /\ held = [n \in Nodes |-> {}]
    /\ received = {}
    /\ faults = 0
    /\ undone = FALSE

InHost(n, d) == Cardinality({h \in held[n] : Slow(h.row) = Slow(d)})

Eligible(n) ==
    {d \in Rows :
        /\ status[d] = "pending"
        /\ claim[d] = NoClaim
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
          /\ held' = [held EXCEPT ![n] = @ \cup {[row |-> d, gen |-> g, result |-> None]}]
    /\ UNCHANGED <<status, received, faults, undone>>

\* webhook.DeliveryWorker.attemptDelivery.
Attempt(n) ==
    \E h \in held[n] :
        /\ h.result = None
        /\ ~(SlowHangs /\ Slow(h.row))
        /\ \/ /\ received' = received \cup {h.row}
              /\ held' = [held EXCEPT ![n] = (@ \ {h}) \cup {[h EXCEPT !.result = "ok"]}]
              /\ UNCHANGED faults
           \/ /\ faults < Faults
              /\ faults' = faults + 1
              /\ held' = [held EXCEPT ![n] = (@ \ {h}) \cup {[h EXCEPT !.result = "failed"]}]
              /\ UNCHANGED received
        /\ UNCHANGED <<status, claim, gen, undone>>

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
          /\ undone' = (undone \/ \E d \in Rows : status[d] = "delivered" /\ next[d] = "pending")
    /\ held' = [held EXCEPT ![n] = @ \ Finished(n)]
    /\ UNCHANGED <<gen, received, faults>>

Crash(n) ==
    /\ held[n] # {}
    /\ faults < Faults
    /\ faults' = faults + 1
    /\ held' = [held EXCEPT ![n] = {}]
    /\ UNCHANGED <<status, claim, gen, received, undone>>

\* The lease runs out. Its holder may still be at work.
Expire(d) ==
    /\ claim[d] # NoClaim
    /\ IF \E h \in held[claim[d].node] : h.row = d /\ h.gen = claim[d].gen
       THEN /\ faults < Faults
            /\ faults' = faults + 1
       ELSE UNCHANGED faults
    /\ claim' = [claim EXCEPT ![d] = NoClaim]
    /\ UNCHANGED <<status, gen, held, received, undone>>

Next ==
    \/ \E n \in Nodes : Claim(n) \/ Attempt(n) \/ Write(n) \/ Crash(n)
    \/ \E d \in Rows : Expire(d)

Fairness ==
    /\ \A n \in Nodes : SF_vars(Claim(n)) /\ WF_vars(Attempt(n)) /\ WF_vars(Write(n))
    /\ \A d \in Rows : WF_vars(Expire(d))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ status \in [Rows -> {"pending", "delivered"}]
    /\ received \subseteq Rows

DeliveredWasReceived == \A d \in Rows : status[d] = "delivered" => d \in received

DeliveredStaysDelivered == ~undone

NeverOverTheBulkhead ==
    Bulkhead => \A n \in Nodes : \A d \in Rows : InHost(n, d) <= PerHost

FastEventuallyDelivered == <>(\A d \in Rows : ~Slow(d) => status[d] = "delivered")

AllEventuallyDelivered == <>(\A d \in Rows : status[d] = "delivered")
=============================================================================
