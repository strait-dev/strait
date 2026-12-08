------------------------------ MODULE RevokeBarrier ------------------------------
\* A revoked API key against the shared cache entry that still says it is valid.
\* The revoke handler commits the revocation, then must make the cache refuse the
\* old entry before it answers success.
EXTENDS Naturals

CONSTANTS
  Nodes,          \* API nodes; the first handles the revoke requests
  Revoker,        \* the node that handles them
  MaxRequests,    \* how many times the operator sends the request
  Fallbacks,      \* TRUE: retry the barrier, then delete the entry, and report failure
                  \* FALSE: a failed barrier write is logged and success is answered
  UseFloor        \* TRUE: the revoking node keeps a process-local floor on failure

VARIABLES
  db,             \* "active" | "revoked": the key row
  l2,             \* "valid" | "barrier" | "absent": the shared entry
  floor,          \* floor[n]: node n refuses the old shared entry
  step,           \* where the current request is
  requests,       \* requests sent
  acked,          \* success was answered
  leaked,         \* a node authenticated the key from the old entry after success
  leakedLocal     \* the revoking node did so after the request failed

vars == <<db, l2, floor, step, requests, acked, leaked, leakedLocal>>

TypeOK ==
  /\ db \in {"active", "revoked"}
  /\ l2 \in {"valid", "barrier", "absent"}
  /\ floor \in [Nodes -> BOOLEAN]
  /\ step \in {"idle", "cas", "cas2", "del", "answered", "failed"}
  /\ requests \in 0..MaxRequests
  /\ acked \in BOOLEAN
  /\ leaked \in BOOLEAN
  /\ leakedLocal \in BOOLEAN

Init ==
  /\ db = "active"
  /\ l2 = "valid"
  /\ floor = [n \in Nodes |-> FALSE]
  /\ step = "idle"
  /\ requests = 0
  /\ acked = FALSE
  /\ leaked = FALSE
  /\ leakedLocal = FALSE

\* handleRevokeAPIKey: the first call commits store.RevokeAPIKey; a retry finds the
\* key already revoked and goes straight to the invalidation.
Request ==
  /\ requests < MaxRequests
  /\ step \in {"idle", "failed"}
  /\ ~acked
  /\ requests' = requests + 1
  /\ db' = "revoked"
  /\ step' = "cas"
  /\ UNCHANGED <<l2, floor, acked, leaked, leakedLocal>>

\* Tier.applyBarrier: Redis answers the compare-and-set.
BarrierWritten ==
  /\ step \in {"cas", "cas2"}
  /\ l2' = "barrier"
  /\ step' = "answered"
  /\ acked' = TRUE
  /\ UNCHANGED <<db, floor, requests, leaked, leakedLocal>>

\* Tier.applyBarrier: the compare-and-set fails.
BarrierFailed ==
  /\ step \in {"cas", "cas2"}
  /\ IF Fallbacks
       THEN /\ step' = IF step = "cas" THEN "cas2" ELSE "del"
            /\ acked' = acked
       ELSE /\ step' = "answered"
            /\ acked' = TRUE
  /\ UNCHANGED <<db, l2, floor, requests, leaked, leakedLocal>>

\* Tier.applyBarrier: the entry is deleted instead.
DeleteWorked ==
  /\ step = "del"
  /\ l2' = "absent"
  /\ step' = "answered"
  /\ acked' = TRUE
  /\ UNCHANGED <<db, floor, requests, leaked, leakedLocal>>

\* Tier.applyBarrier: the delete fails too. floorSet.raise on the revoking node, and
\* the handler answers 503.
DeleteFailed ==
  /\ step = "del"
  /\ step' = "failed"
  /\ floor' = IF UseFloor THEN [floor EXCEPT ![Revoker] = TRUE] ELSE floor
  /\ UNCHANGED <<db, l2, requests, acked, leaked, leakedLocal>>

\* Tier.loadVersionedThroughL2: a node reads the shared entry and authenticates
\* from it unless its floor refuses the entry.
ServeFromEntry(n) ==
  /\ l2 = "valid"
  /\ ~floor[n]
  /\ db = "revoked"
  /\ leaked' = (leaked \/ acked)
  /\ leakedLocal' = (leakedLocal \/ (n = Revoker /\ step = "failed"))
  /\ UNCHANGED <<db, l2, floor, step, requests, acked>>

Next ==
  \/ Request
  \/ BarrierWritten
  \/ BarrierFailed
  \/ DeleteWorked
  \/ DeleteFailed
  \/ \E n \in Nodes : ServeFromEntry(n)

Spec == Init /\ [][Next]_vars

\* Once success was answered, no node serves the revoked key from the old entry.
NoServeAfterSuccess == ~leaked

\* After a failed request the node that handled it already refuses the old entry.
RevokerRefusesAfterFailure == ~leakedLocal
==================================================================================
