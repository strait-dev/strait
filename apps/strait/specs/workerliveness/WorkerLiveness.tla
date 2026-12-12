--------------------------- MODULE WorkerLiveness ---------------------------
(***************************************************************************)
(* One worker stream on a gateway node, the batched write of its stream    *)
(* lease, the cleanup of a closed stream, and another node's sweep of      *)
(* lost workers. Time is counted in ticks.                                 *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Lease,          \* stream lease, from the heartbeat it is based on
    HeartbeatEvery, \* longest gap between heartbeats of a live stream
    FlushEvery,     \* longest gap between flush attempts of a live node
    MaxFailures,    \* flushes that may fail
    MaxTime,
    Guards          \* the protections of the code that are switched on

ASSUME Guards \subseteq {"leaseFromHeartbeat", "flushBeforeOffline"}

VARIABLES
    clock,
    node,       \* "up" or "dead"
    stream,     \* "connected", "closing" (deregistered) or "closed"
    heartbeat,  \* time of the last heartbeat the node handled
    flushedAt,  \* time of the last flush attempt
    snapshot,   \* what a flush in progress is about to write
    rowLease,   \* workers.stream_lease_expires_at
    rowStatus,  \* workers.status
    task,       \* the open worker task: "open" or "requeued"
    failures,
    sweptLive   \* history: the sweep took the task of a live stream

vars == <<clock, node, stream, heartbeat, flushedAt, snapshot, rowLease,
          rowStatus, task, failures, sweptLive>>

NoSnapshot == [taken |-> FALSE, lease |-> 0]

Init ==
    /\ clock = 0 /\ node = "up" /\ stream = "connected"
    /\ heartbeat = 0 /\ flushedAt = 0 /\ snapshot = NoSnapshot
    \* Registration writes the row and its first lease at once.
    /\ rowLease = Lease /\ rowStatus = "active" /\ task = "open"
    /\ failures = 0 /\ sweptLive = FALSE

Live == node = "up" /\ stream = "connected"

\* handleHeartbeat records the time in memory and writes nothing.
Heartbeat ==
    /\ Live /\ heartbeat < clock
    /\ heartbeat' = clock
    /\ UNCHANGED <<clock, node, stream, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive>>

\* workerLiveness.flush reads the registry under the flush lock.
FlushRead ==
    /\ Live /\ ~snapshot.taken
    /\ snapshot' = [taken |-> TRUE,
                    lease |-> IF "leaseFromHeartbeat" \in Guards
                              THEN heartbeat + Lease ELSE clock + Lease]
    /\ flushedAt' = clock
    /\ UNCHANGED <<clock, node, stream, heartbeat, rowLease, rowStatus, task,
                   failures, sweptLive>>

\* store.FlushWorkerLiveness: one UPDATE that never moves a lease back.
FlushWrite ==
    /\ node = "up" /\ snapshot.taken
    /\ rowLease' = IF snapshot.lease > rowLease THEN snapshot.lease ELSE rowLease
    /\ rowStatus' = "active"
    /\ snapshot' = NoSnapshot
    /\ UNCHANGED <<clock, node, stream, heartbeat, flushedAt, task, failures,
                   sweptLive>>

FlushFail ==
    /\ node = "up" /\ snapshot.taken /\ failures < MaxFailures
    /\ snapshot' = NoSnapshot
    /\ failures' = failures + 1
    /\ UNCHANGED <<clock, node, stream, heartbeat, flushedAt, rowLease,
                   rowStatus, task, sweptLive>>

\* The stream ends and cleanupRegistration deregisters it.
Disconnect ==
    /\ Live
    /\ stream' = "closing"
    /\ UNCHANGED <<clock, node, heartbeat, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive>>

\* finalizeDisconnect: requeue the open tasks and mark the worker offline.
\* With "flushBeforeOffline" it first waits for a flush that already read the
\* stream.
Cleanup ==
    /\ node = "up" /\ stream = "closing"
    /\ "flushBeforeOffline" \in Guards => ~snapshot.taken
    /\ stream' = "closed"
    /\ rowStatus' = "offline"
    /\ task' = "requeued"
    /\ UNCHANGED <<clock, node, heartbeat, flushedAt, snapshot, rowLease,
                   failures, sweptLive>>

Crash ==
    /\ node = "up"
    /\ node' = "dead"
    /\ snapshot' = NoSnapshot
    /\ UNCHANGED <<clock, stream, heartbeat, flushedAt, rowLease, rowStatus,
                   task, failures, sweptLive>>

\* RecoverStaleWorkerTasks and EvictStaleWorkers on another node.
Sweep ==
    /\ rowLease < clock /\ task = "open"
    /\ task' = "requeued"
    /\ rowStatus' = "offline"
    /\ sweptLive' = (sweptLive \/ Live)
    /\ UNCHANGED <<clock, node, stream, heartbeat, flushedAt, snapshot,
                   rowLease, failures>>

\* Time passes only while a live stream is neither behind on its heartbeat nor
\* a live node behind on its flush. A silent stream is closed by the gateway,
\* which is the Disconnect step.
Tick ==
    /\ clock < MaxTime
    /\ Live => clock - heartbeat < HeartbeatEvery
    /\ Live => clock - flushedAt < FlushEvery
    /\ ~snapshot.taken
    /\ clock' = clock + 1
    /\ UNCHANGED <<node, stream, heartbeat, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive>>

Next ==
    \/ Heartbeat \/ FlushRead \/ FlushWrite \/ FlushFail
    \/ Disconnect \/ Cleanup \/ Crash \/ Sweep \/ Tick

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ node \in {"up", "dead"}
    /\ stream \in {"connected", "closing", "closed"}
    /\ heartbeat \in 0..MaxTime
    /\ rowStatus \in {"active", "offline"}
    /\ task \in {"open", "requeued"}

\* A run of a live stream is never given to another worker.
LiveStreamKeepsItsTask == ~sweptLive

\* A lost worker is noticed no later than when every heartbeat wrote the lease
\* itself: the row never promises more than the last heartbeat did.
LeaseNeverOutlivesHeartbeat == rowLease <= heartbeat + Lease

\* A cleaned up worker stays offline.
OfflineStaysOffline == stream = "closed" => rowStatus = "offline"

=============================================================================
