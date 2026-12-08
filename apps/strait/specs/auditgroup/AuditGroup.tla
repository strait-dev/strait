----------------------------- MODULE AuditGroup -----------------------------
(***************************************************************************)
(* The group commit of worker lifecycle audit events: streams submit an    *)
(* event and wait, one committer takes everything queued (up to a batch)  *)
(* and appends it in one transaction, and the waiters are released only    *)
(* after that commit. Streams are numbered; odd streams belong to project  *)
(* 1 and even streams to project 2, so a batch can hold several projects. *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,          \* streams, each submitting one event
    MaxBatch,   \* most events one commit carries
    Guards      \* the protections of the code that are switched on

ASSUME Guards \subseteq {"ackAfterCommit", "fifo", "lonelyCommit"}

Streams == 1..N
Projects == {1, 2}
ProjectOf(s) == IF s % 2 = 1 THEN 1 ELSE 2

VARIABLES
    phase,      \* per stream: "new", "queued", "acked", "gone" (caller left) or "lost" (crash)
    queue,      \* streams whose event waits for the committer
    batch,      \* the batch the committer holds
    committed,  \* the transaction of batch has committed
    chain,      \* per project: the streams whose entries are in its chain, in order
    arrivals,   \* queue path only: the order events joined the queue
    before,     \* per stream: the streams already acked when it submitted
    node,       \* "up" or "dead"
    shutting,   \* the committer has been told to stop
    closed      \* the committer has stopped; later events append on their own

vars == <<phase, queue, batch, committed, chain, arrivals, before, node, shutting, closed>>

Range(seq) == {seq[i] : i \in 1..Len(seq)}
Min(a, b) == IF a < b THEN a ELSE b

Init ==
    /\ phase = [s \in Streams |-> "new"]
    /\ queue = <<>> /\ batch = <<>> /\ committed = FALSE
    /\ chain = [p \in Projects |-> <<>>]
    /\ arrivals = <<>>
    /\ before = [s \in Streams |-> {}]
    /\ node = "up" /\ shutting = FALSE /\ closed = FALSE

Acked == {s \in Streams : phase[s] = "acked"}

AppendAll(c, seq) ==
    [p \in Projects |->
        c[p] \o SelectSeq(seq, LAMBDA s: ProjectOf(s) = p)]

\* auditGroup.submit: the event joins the queue under the lock that Close also takes.
Submit(s) ==
    /\ node = "up" /\ ~closed /\ phase[s] = "new"
    /\ phase' = [phase EXCEPT ![s] = "queued"]
    /\ queue' = Append(queue, s)
    /\ arrivals' = Append(arrivals, s)
    /\ before' = [before EXCEPT ![s] = Acked]
    /\ UNCHANGED <<batch, committed, chain, node, shutting, closed>>

\* auditGroup.submit after the committer stopped: the event appends on its own.
Direct(s) ==
    /\ node = "up" /\ closed /\ phase[s] = "new"
    /\ phase' = [phase EXCEPT ![s] = "acked"]
    /\ chain' = AppendAll(chain, <<s>>)
    /\ before' = [before EXCEPT ![s] = Acked]
    /\ UNCHANGED <<queue, batch, committed, arrivals, node, shutting, closed>>

\* auditGroup.run: take what is queued, up to the batch size.
Take ==
    /\ node = "up" /\ batch = <<>> /\ queue # <<>>
    /\ ("lonelyCommit" \in Guards \/ Len(queue) >= MaxBatch)
    /\ LET n == Min(MaxBatch, Len(queue))
           taken == IF "fifo" \in Guards THEN SubSeq(queue, 1, n)
                    ELSE SubSeq(queue, Len(queue) - n + 1, Len(queue))
           left == IF "fifo" \in Guards THEN SubSeq(queue, n + 1, Len(queue))
                   ELSE SubSeq(queue, 1, Len(queue) - n)
       IN /\ batch' = taken
          /\ queue' = left
          \* Without ackAfterCommit a waiter is released as soon as its batch is taken.
          /\ phase' = IF "ackAfterCommit" \in Guards THEN phase
                      ELSE [s \in Streams |->
                              IF s \in Range(taken) /\ phase[s] = "queued" THEN "acked" ELSE phase[s]]
    /\ UNCHANGED <<committed, chain, arrivals, before, node, shutting, closed>>

\* store.AppendAuditEvents: every entry of the batch in one transaction.
Commit ==
    /\ node = "up" /\ batch # <<>> /\ ~committed
    /\ chain' = AppendAll(chain, batch)
    /\ committed' = TRUE
    /\ UNCHANGED <<phase, queue, batch, arrivals, before, node, shutting, closed>>

\* auditGroup.run: the waiters of the committed batch are released.
Release ==
    /\ node = "up" /\ committed
    /\ phase' = [s \in Streams |->
                    IF s \in Range(batch) /\ phase[s] = "queued" THEN "acked" ELSE phase[s]]
    /\ batch' = <<>> /\ committed' = FALSE
    /\ UNCHANGED <<queue, chain, arrivals, before, node, shutting, closed>>

\* The caller's context ended while it waited. Its entry stays where it is.
Cancel(s) ==
    /\ phase[s] = "queued"
    /\ phase' = [phase EXCEPT ![s] = "gone"]
    /\ UNCHANGED <<queue, batch, committed, chain, arrivals, before, node, shutting, closed>>

\* Serve stops the stream work after the graceful stop.
Shutdown ==
    /\ node = "up" /\ ~shutting
    /\ shutting' = TRUE
    /\ UNCHANGED <<phase, queue, batch, committed, chain, arrivals, before, node, closed>>

\* auditGroup.run closes the queue once nothing is queued or in flight.
Close ==
    /\ node = "up" /\ shutting /\ ~closed /\ queue = <<>> /\ batch = <<>>
    /\ closed' = TRUE
    /\ UNCHANGED <<phase, queue, batch, committed, chain, arrivals, before, node, shutting>>

\* The node dies. Waiting streams die with it; committed entries stay.
Crash ==
    /\ node = "up"
    /\ node' = "dead"
    /\ queue' = <<>> /\ batch' = <<>> /\ committed' = FALSE
    /\ phase' = [s \in Streams |-> IF phase[s] = "queued" THEN "lost" ELSE phase[s]]
    /\ UNCHANGED <<chain, arrivals, before, shutting, closed>>

Next ==
    \/ \E s \in Streams : Submit(s) \/ Direct(s) \/ Cancel(s)
    \/ Take \/ Commit \/ Release \/ Shutdown \/ Close \/ Crash

Spec == Init /\ [][Next]_vars /\ WF_vars(Take) /\ WF_vars(Commit) /\ WF_vars(Release) /\ WF_vars(Close)

TypeOK ==
    /\ phase \in [Streams -> {"new", "queued", "acked", "gone", "lost"}]
    /\ queue \in Seq(Streams) /\ batch \in Seq(Streams)
    /\ chain \in [Projects -> Seq(Streams)]

\* A stream counts as connected only after its entry is in the chain, crash or not.
AckedAreCommitted ==
    \A s \in Streams : phase[s] = "acked" => s \in Range(chain[ProjectOf(s)])

\* No event is appended twice.
NoDuplicate ==
    \A p \in Projects : \A i, j \in 1..Len(chain[p]) : chain[p][i] = chain[p][j] => i = j

InRightChain ==
    \A p \in Projects : \A i \in 1..Len(chain[p]) : ProjectOf(chain[p][i]) = p

PositionIn(seq, s) == CHOOSE i \in 1..Len(seq) : seq[i] = s

\* An event submitted after another was acked comes after it in their project's chain.
RealTimeOrder ==
    \A p \in Projects : \A i, j \in 1..Len(chain[p]) :
        chain[p][i] \in before[chain[p][j]] => i < j

\* Events that joined the queue are appended in the order they joined it.
QueueOrder ==
    \A p \in Projects : \A i, j \in 1..Len(chain[p]) :
        (i < j /\ chain[p][i] \in Range(arrivals) /\ chain[p][j] \in Range(arrivals))
            => PositionIn(arrivals, chain[p][i]) < PositionIn(arrivals, chain[p][j])

\* A waiting stream is released, left, or lost with its node.
Progress ==
    \A s \in Streams : phase[s] = "queued" ~> phase[s] \in {"acked", "gone", "lost"}
=============================================================================
