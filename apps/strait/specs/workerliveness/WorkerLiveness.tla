--------------------------- MODULE WorkerLiveness ---------------------------
(***************************************************************************)
(* One worker on a gateway node, the batched write of its stream lease,    *)
(* the cleanup of its closed stream, and another node's sweep of lost      *)
(* workers. The worker may connect again before the node saw its stream    *)
(* end. Each stream has a registration, the row names one of them, and the *)
(* write of a new one may fail, lose its answer or come late. Time is      *)
(* counted in ticks. The clock of the node may be slow or fast.            *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    Lease,          \* stream lease, from the heartbeat it is based on
    HeartbeatEvery, \* longest gap between heartbeats of a live stream
    FlushEvery,     \* longest gap between flush attempts of a live node
    MaxFailures,    \* flushes that may fail
    MaxTime,
    MaxReconnects,
    SlowBy, FastBy, \* how far the clock of the node may be behind or ahead
    Guards          \* the protections of the code that are switched on

ASSUME Guards \subseteq {"leaseFromHeartbeat", "flushBeforeOffline", "namesTheChain", "databaseClock",
                   "offlineIsFree"}

VARIABLES
    clock,      \* the clock of the database, which judges every lease
    skew,       \* the clock of the node minus that of the database
    node,       \* "up" or "dead"
    stream,     \* "connected", "closing" (deregistered) or "closed"
    heartbeat,  \* time of the last heartbeat the node handled
    flushedAt,  \* time of the last flush attempt
    snapshot,   \* what a flush in progress is about to write
    rowLease,   \* workers.stream_lease_expires_at
    rowStatus,  \* workers.status
    task,       \* the open worker task: "open" or "requeued"
    failures,
    sweptLive,  \* history: the sweep took the task of a live stream
    own,        \* the registration of the newest stream, counted from 1
    known,      \* the newest one whose write was answered, or 0
    rowNames,   \* workers.registration_id
    writes      \* registrations whose row write may still land

chain == <<own, known, rowNames, writes>>
vars == <<clock, skew, node, stream, heartbeat, flushedAt, snapshot, rowLease,
          rowStatus, task, failures, sweptLive, chain>>

Registrations == 1..MaxReconnects + 1
NoSnapshot == [taken |-> FALSE, lease |-> 0, own |-> 0, names |-> {}]

\* The end of the lease that the row gets for a heartbeat. With "databaseClock" the node sends how old
\* the heartbeat is, and the database counts from its own clock. Without it the node sends a time of its clock.
LeaseFrom(beat) == beat + Lease + (IF "databaseClock" \in Guards THEN 0 ELSE skew)

Init ==
    /\ skew \in {-SlowBy, 0, FastBy}
    /\ clock = 0 /\ node = "up" /\ stream = "connected"
    /\ heartbeat = 0 /\ flushedAt = 0 /\ snapshot = NoSnapshot
    \* Registration writes the row and its first lease at once.
    /\ rowLease = LeaseFrom(0) /\ rowStatus = "active" /\ task = "open"
    /\ failures = 0 /\ sweptLive = FALSE
    \* The answer of that write may be lost.
    /\ own = 1 /\ known \in {0, 1} /\ rowNames = 1 /\ writes = {}

Live == node = "up" /\ stream = "connected"

\* handleHeartbeat records the time in memory and writes nothing.
Heartbeat ==
    /\ Live /\ heartbeat < clock
    /\ heartbeat' = clock
    /\ UNCHANGED <<clock, skew, node, stream, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive, chain>>

\* The registrations a flush takes for its worker's: all of them while it does not
\* know that the row names one of its streams.
Names ==
    IF known = 0 THEN Registrations
    ELSE IF "namesTheChain" \in Guards THEN 1..own ELSE {known}

\* workerLiveness.flush reads the registry under the flush lock.
FlushRead ==
    /\ Live /\ ~snapshot.taken
    /\ snapshot' = [taken |-> TRUE,
                    lease |-> IF "leaseFromHeartbeat" \in Guards
                              THEN LeaseFrom(heartbeat) ELSE LeaseFrom(clock),
                    own |-> IF known = 0 THEN 0 ELSE own, names |-> Names]
    /\ flushedAt' = clock
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, rowLease, rowStatus, task,
                   failures, sweptLive, chain>>

\* store.FlushWorkerLiveness: one UPDATE that never moves a lease back. A row of
\* another registration is left as it is.
FlushWrite ==
    /\ node = "up" /\ snapshot.taken
    /\ IF rowNames \in snapshot.names
       THEN /\ rowLease' = IF snapshot.lease > rowLease THEN snapshot.lease ELSE rowLease
            /\ rowStatus' = "active"
            /\ rowNames' = IF snapshot.own > 0 /\ "namesTheChain" \in Guards
                           THEN snapshot.own ELSE rowNames
       ELSE UNCHANGED <<rowLease, rowStatus, rowNames>>
    /\ snapshot' = NoSnapshot
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, flushedAt, task, failures,
                   sweptLive, own, known, writes>>

FlushFail ==
    /\ node = "up" /\ snapshot.taken /\ failures < MaxFailures
    /\ snapshot' = NoSnapshot
    /\ failures' = failures + 1
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, flushedAt, rowLease,
                   rowStatus, task, sweptLive, chain>>

\* The worker connects again here before the node saw its stream end.
Reconnect ==
    /\ Live /\ own <= MaxReconnects
    /\ own' = own + 1 /\ heartbeat' = clock
    /\ writes' = writes \cup {[reg |-> own + 1, lease |-> LeaseFrom(clock), at |-> clock]}
    /\ UNCHANGED <<clock, skew, node, stream, flushedAt, snapshot, rowLease, rowStatus,
                   task, failures, sweptLive, known, rowNames>>

\* store.RegisterWorker. Its answer may be lost, also when a newer stream is there by now.
RowWrite(w) ==
    /\ writes' = writes \ {w}
    /\ rowNames' = w.reg /\ rowLease' = w.lease /\ rowStatus' = "active"
    /\ known' \in {known} \cup (IF w.reg = own THEN {own} ELSE {})
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, flushedAt, snapshot, task,
                   failures, sweptLive, own>>

RowWriteFails(w) ==
    /\ writes' = writes \ {w}
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive, own, known, rowNames>>

\* The stream ends and cleanupRegistration deregisters it.
Disconnect ==
    /\ Live
    /\ stream' = "closing"
    /\ UNCHANGED <<clock, skew, node, heartbeat, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive, chain>>

\* finalizeDisconnect: requeue the open tasks and mark the worker offline.
\* With "flushBeforeOffline" it first waits for a flush that already read the
\* stream.
Cleanup ==
    /\ node = "up" /\ stream = "closing" /\ writes = {}
    /\ "flushBeforeOffline" \in Guards => ~snapshot.taken
    /\ stream' = "closed"
    /\ rowStatus' = "offline"
    /\ task' = "requeued"
    /\ UNCHANGED <<clock, skew, node, heartbeat, flushedAt, snapshot, rowLease,
                   failures, sweptLive, chain>>

Crash ==
    /\ node = "up"
    /\ node' = "dead"
    /\ snapshot' = NoSnapshot
    /\ UNCHANGED <<clock, skew, stream, heartbeat, flushedAt, rowLease, rowStatus,
                   task, failures, sweptLive, chain>>

\* RecoverStaleWorkerTasks and EvictStaleWorkers on another node.
Sweep ==
    /\ rowLease < clock /\ task = "open"
    /\ task' = "requeued"
    /\ rowStatus' = "offline"
    /\ sweptLive' = (sweptLive \/ Live)
    /\ UNCHANGED <<clock, skew, node, stream, heartbeat, flushedAt, snapshot,
                   rowLease, failures, chain>>

\* Time passes only while a live stream is neither behind on its heartbeat nor
\* a live node behind on its flush. A silent stream is closed by the gateway,
\* which is the Disconnect step. A row write lands within a tick of its start.
Tick ==
    /\ clock < MaxTime
    /\ Live => clock - heartbeat < HeartbeatEvery
    /\ Live => clock - flushedAt < FlushEvery
    /\ ~snapshot.taken
    /\ \A w \in writes : w.at = clock
    /\ clock' = clock + 1
    /\ UNCHANGED <<skew, node, stream, heartbeat, flushedAt, snapshot, rowLease,
                   rowStatus, task, failures, sweptLive, chain>>

Next ==
    \/ Heartbeat \/ FlushRead \/ FlushWrite \/ FlushFail
    \/ Reconnect \/ \E w \in writes : RowWrite(w) \/ RowWriteFails(w)
    \/ Disconnect \/ Cleanup \/ Crash \/ Sweep \/ Tick

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ node \in {"up", "dead"}
    /\ stream \in {"connected", "closing", "closed"}
    /\ heartbeat \in 0..MaxTime
    /\ rowStatus \in {"active", "offline"}
    /\ task \in {"open", "requeued"}
    /\ own \in Registrations /\ known \in 0..own /\ rowNames \in 1..own

\* A run of a live stream is never given to another worker.
LiveStreamKeepsItsTask == ~sweptLive

\* A lost worker is noticed no later than when every heartbeat wrote the lease
\* itself: the row never promises more than the last heartbeat did.
LeaseNeverOutlivesHeartbeat == rowLease <= heartbeat + Lease

\* store.RegisterWorker lets another API key take the worker's id, when no task of it is open. A lease ends
\* after its last tick, as it does for the sweep.
IdIsFree ==
    \/ rowLease < clock
    \/ "offlineIsFree" \in Guards /\ rowStatus = "offline"

\* The id of a connected worker is not for another key.
LiveStreamKeepsItsId == Live => ~IdIsFree

\* The id of a worker whose stream was cleaned up is, at once: its key may have been rotated.
ClosedStreamFreesItsId == stream = "closed" => IdIsFree

\* A cleaned up worker stays offline.
OfflineStaysOffline == stream = "closed" => rowStatus = "offline"

=============================================================================
