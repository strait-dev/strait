------------------------------ MODULE RevokeBarrier ------------------------------
\* A revoked API key against the shared cache entry that still says it is valid.
\* The revoke handler commits the revocation, then must make the cache refuse the
\* old entry before it answers success. The same commit writes an outbox row, and
\* the relay writes the barrier again until Redis takes it, so an entry that no
\* handler could clear is cleared once Redis answers.
EXTENDS Naturals

CONSTANTS
  Nodes,          \* API nodes; the first handles the revoke requests
  Revoker,        \* the node that handles them
  MaxRequests,    \* how many times the operator sends the request
  Fallbacks,      \* TRUE: retry the barrier, then delete the entry, and report failure
                  \* FALSE: a failed barrier write is logged and success is answered
  UseFloor,       \* TRUE: the revoking node keeps a process-local floor on failure
  Relay,          \* TRUE: the change commits an outbox row that the relay delivers
  AckedWrite,     \* TRUE: the relay marks the row delivered only after the barrier is in L2
  KeepOnFailure,  \* TRUE: a request that answers 503 after the revoke commits it
                  \* FALSE: the 503 rolls the request transaction back, the revoke with it
  MaxFlaps        \* how often Redis goes down; after that it stays up

VARIABLES
  db,             \* "active" | "revoked": the key row
  l2,             \* "valid" | "barrier" | "absent": the shared entry
  floor,          \* floor[n]: node n refuses the old shared entry
  step,           \* where the current request is
  requests,       \* requests sent
  acked,          \* success was answered
  leaked,         \* a node authenticated the key from the old entry after success
  leakedLocal,    \* the revoking node did so after the request failed
  outbox,         \* "none" | "pending" | "delivered": the row the change committed
  redisUp,        \* Redis takes writes
  flaps           \* times Redis went down

vars == <<db, l2, floor, step, requests, acked, leaked, leakedLocal, outbox, redisUp, flaps>>

\* Every action below leaves the relay and Redis variables alone unless it names them.
relay == <<outbox, redisUp, flaps>>

TypeOK ==
  /\ db \in {"active", "revoked"}
  /\ l2 \in {"valid", "barrier", "absent"}
  /\ floor \in [Nodes -> BOOLEAN]
  /\ step \in {"idle", "cas", "cas2", "del", "answered", "failed"}
  /\ requests \in 0..MaxRequests
  /\ acked \in BOOLEAN
  /\ leaked \in BOOLEAN
  /\ leakedLocal \in BOOLEAN
  /\ outbox \in {"none", "pending", "delivered"}
  /\ redisUp \in BOOLEAN
  /\ flaps \in 0..MaxFlaps

Init ==
  /\ db = "active"
  /\ l2 = "valid"
  /\ floor = [n \in Nodes |-> FALSE]
  /\ step = "idle"
  /\ requests = 0
  /\ acked = FALSE
  /\ leaked = FALSE
  /\ leakedLocal = FALSE
  /\ outbox = "none"
  /\ redisUp = TRUE
  /\ flaps = 0

\* handleRevokeAPIKey: the first call commits store.RevokeAPIKey; a retry finds the
\* key already revoked and goes straight to the invalidation.
Request ==
  /\ requests < MaxRequests
  /\ step \in {"idle", "failed"}
  /\ ~acked
  /\ requests' = requests + 1
  /\ db' = "revoked"
  /\ step' = "cas"
  \* The row is written by the capture trigger in the statement that changes the data.
  /\ outbox' = IF Relay /\ outbox = "none" THEN "pending" ELSE outbox
  /\ UNCHANGED <<l2, floor, acked, leaked, leakedLocal, redisUp, flaps>>

\* Tier.applyBarrier: Redis answers the compare-and-set.
BarrierWritten ==
  /\ step \in {"cas", "cas2"}
  /\ l2' = "barrier"
  /\ step' = "answered"
  /\ acked' = TRUE
  /\ UNCHANGED <<db, floor, requests, leaked, leakedLocal, relay>>

\* Tier.applyBarrier: the compare-and-set fails.
BarrierFailed ==
  /\ step \in {"cas", "cas2"}
  /\ IF Fallbacks
       THEN /\ step' = IF step = "cas" THEN "cas2" ELSE "del"
            /\ acked' = acked
       ELSE /\ step' = "answered"
            /\ acked' = TRUE
  /\ UNCHANGED <<db, l2, floor, requests, leaked, leakedLocal, relay>>

\* Tier.applyBarrier: the entry is deleted instead.
DeleteWorked ==
  /\ step = "del"
  /\ l2' = "absent"
  /\ step' = "answered"
  /\ acked' = TRUE
  /\ UNCHANGED <<db, floor, requests, leaked, leakedLocal, relay>>

\* rollsBackRequestTx: what a 503 does to the revoke and its outbox row.
KeepOrUndo ==
  IF KeepOnFailure
    THEN UNCHANGED <<db, outbox>>
    ELSE /\ db' = "active"
         /\ outbox' = "none"

\* Tier.applyBarrier: the delete fails too. floorSet.raise on the revoking node, and
\* the handler answers 503.
DeleteFailed ==
  /\ step = "del"
  /\ step' = "failed"
  /\ floor' = IF UseFloor THEN [floor EXCEPT ![Revoker] = TRUE] ELSE floor
  /\ KeepOrUndo
  /\ UNCHANGED <<l2, requests, acked, leaked, leakedLocal, redisUp, flaps>>

\* handleRevokeAPIKey: the cache took the barrier, but the broadcast to the worker
\* streams fails. The handler answers 503.
BroadcastFailed ==
  /\ step \in {"cas", "cas2"}
  /\ l2' = "barrier"
  /\ step' = "failed"
  /\ KeepOrUndo
  /\ UNCHANGED <<floor, requests, acked, leaked, leakedLocal, redisUp, flaps>>

\* Tier.loadVersionedThroughL2: a node reads the shared entry and authenticates
\* from it unless its floor refuses the entry.
ServeFromEntry(n) ==
  /\ l2 = "valid"
  /\ ~floor[n]
  /\ db = "revoked"
  /\ leaked' = (leaked \/ acked)
  /\ leakedLocal' = (leakedLocal \/ (n = Revoker /\ step = "failed"))
  /\ UNCHANGED <<db, l2, floor, step, requests, acked, relay>>

\* Relay.writeBarrier then MarkOutboxEvents, in one pass: the barrier goes to L2
\* through cache.BarrierWriter and the row is marked delivered only if that worked.
RelayWrites ==
  /\ outbox = "pending"
  /\ redisUp
  /\ l2' = IF l2 = "valid" THEN "barrier" ELSE l2
  /\ outbox' = "delivered"
  /\ UNCHANGED <<db, floor, step, requests, acked, leaked, leakedLocal, redisUp, flaps>>

\* The write fails, the row stays pending and the pass retries after a backoff.
\* Without AckedWrite the row is marked delivered anyway, as the best-effort bus
\* message did.
RelayFails ==
  /\ outbox = "pending"
  /\ ~redisUp
  /\ outbox' = IF AckedWrite THEN "pending" ELSE "delivered"
  /\ UNCHANGED <<db, l2, floor, step, requests, acked, leaked, leakedLocal, redisUp, flaps>>

RedisFails ==
  /\ redisUp
  /\ flaps < MaxFlaps
  /\ redisUp' = FALSE
  /\ flaps' = flaps + 1
  /\ UNCHANGED <<db, l2, floor, step, requests, acked, leaked, leakedLocal, outbox>>

RedisRecovers ==
  /\ ~redisUp
  /\ redisUp' = TRUE
  /\ UNCHANGED <<db, l2, floor, step, requests, acked, leaked, leakedLocal, outbox, flaps>>

Next ==
  \/ Request
  \/ BarrierWritten
  \/ BarrierFailed
  \/ DeleteWorked
  \/ DeleteFailed
  \/ BroadcastFailed
  \/ \E n \in Nodes : ServeFromEntry(n)
  \/ RelayWrites
  \/ RelayFails
  \/ RedisFails
  \/ RedisRecovers

Spec == Init /\ [][Next]_vars /\ WF_vars(RelayWrites) /\ WF_vars(RedisRecovers)

\* Once success was answered, no node serves the revoked key from the old entry.
NoServeAfterSuccess == ~leaked

\* A request that failed after the revoke leaves the key revoked.
FailedRevokeStands == step = "failed" => db = "revoked"

\* After a failed request the node that handled it already refuses the old entry.
RevokerRefusesAfterFailure == ~leakedLocal

\* The row is never marked delivered while the old entry can still be served.
DeliveredImpliesBarrier == outbox = "delivered" => l2 # "valid"

\* A committed revocation is eventually refused by the shared cache, whatever the
\* handler managed: Redis comes back and the relay writes the barrier.
ClosedByRelay == (db = "revoked") ~> (l2 # "valid")
==================================================================================
