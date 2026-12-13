----------------------------- MODULE AuditGroup -----------------------------
(***************************************************************************)
(* The group commit of worker lifecycle audit events: streams submit an    *)
(* event and wait, one committer takes everything queued (up to a batch)  *)
(* and appends it in one transaction, and the waiters are released only    *)
(* after that commit. Streams are numbered; odd streams belong to project  *)
(* 1 and even streams to project 2, so a batch can hold several projects. *)
(* While the database is away the committer keeps its batch and tries it   *)
(* again, the events behind it wait in a bounded queue, and the streams    *)
(* are told to go on without waiting.                                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,          \* streams, each submitting one event
    MaxBatch,   \* most events one commit carries
    MaxQueue,   \* most events the queue holds
    Outages,    \* how often the database goes away
    Guards      \* the protections of the code that are switched on

ASSUME Guards \subseteq {"ackAfterCommit", "fifo", "lonelyCommit", "hold", "releaseInOutage", "eventIds"}

Streams == 1..N
Projects == {1, 2}
ProjectOf(s) == IF s % 2 = 1 THEN 1 ELSE 2

VARIABLES
    phase,      \* per stream: "new", "queued", "acked", "held" (goes on, its event is not stored),
                \* "gone" (caller left) or "lost" (crash)
    queue,      \* streams whose event waits for the committer
    batch,      \* the batch the committer holds
    committed,  \* the transaction of batch has committed
    chain,      \* per project: the streams whose entries are in its chain, in order
    arrivals,   \* queue path only: the order events joined the queue
    before,     \* per stream: the streams already acked when it submitted
    node,       \* "up" or "dead"
    shutting,   \* the committer has been told to stop
    closed,     \* the committer has stopped; later events append on their own
    db,         \* "up" or "away"
    outages,    \* outages so far
    known,      \* the committer has seen that the database is away
    logged      \* streams whose event was given up: logged whole and counted as lost

dbVars == <<db, outages, known, logged>>
vars == <<phase, queue, batch, committed, chain, arrivals, before, node, shutting, closed, dbVars>>

Range(seq) == {seq[i] : i \in 1..Len(seq)}
Min(a, b) == IF a < b THEN a ELSE b

Init ==
    /\ phase = [s \in Streams |-> "new"]
    /\ queue = <<>> /\ batch = <<>> /\ committed = FALSE
    /\ chain = [p \in Projects |-> <<>>]
    /\ arrivals = <<>>
    /\ before = [s \in Streams |-> {}]
    /\ node = "up" /\ shutting = FALSE /\ closed = FALSE
    /\ db = "up" /\ outages = 0 /\ known = FALSE /\ logged = {}

Acked == {s \in Streams : phase[s] = "acked"}

AppendAll(c, seq) ==
    [p \in Projects |->
        c[p] \o SelectSeq(seq, LAMBDA s: ProjectOf(s) = p)]

\* auditGroup.submit: the event joins the queue under the lock that Close also takes. With the queue
\* full it waits for room.
Submit(s) ==
    /\ node = "up" /\ ~closed /\ phase[s] = "new" /\ Len(queue) < MaxQueue
    /\ phase' = [phase EXCEPT ![s] = "queued"]
    /\ queue' = Append(queue, s)
    /\ arrivals' = Append(arrivals, s)
    /\ before' = [before EXCEPT ![s] = Acked]
    /\ UNCHANGED <<batch, committed, chain, node, shutting, closed, dbVars>>

\* auditGroup.submit with the queue full while the database is away: nothing would make room.
SubmitFull(s) ==
    /\ node = "up" /\ ~closed /\ phase[s] = "new" /\ Len(queue) >= MaxQueue /\ known
    /\ phase' = [phase EXCEPT ![s] = "held"]
    /\ logged' = logged \cup {s}
    /\ UNCHANGED <<queue, batch, committed, chain, arrivals, before, node, shutting, closed, db, outages, known>>

\* auditGroup.submit while the database is away: the caller goes on, its event stays in the queue.
Hold(s) ==
    /\ node = "up" /\ known /\ phase[s] = "queued" /\ "releaseInOutage" \in Guards
    /\ phase' = [phase EXCEPT ![s] = "held"]
    /\ UNCHANGED <<queue, batch, committed, chain, arrivals, before, node, shutting, closed, dbVars>>

\* auditGroup.submit after the committer stopped: the event appends on its own.
Direct(s) ==
    /\ node = "up" /\ closed /\ phase[s] = "new"
    /\ phase' = [phase EXCEPT ![s] = IF db = "up" THEN "acked" ELSE "held"]
    /\ chain' = IF db = "up" THEN AppendAll(chain, <<s>>) ELSE chain
    /\ logged' = IF db = "up" THEN logged ELSE logged \cup {s}
    /\ before' = [before EXCEPT ![s] = Acked]
    /\ UNCHANGED <<queue, batch, committed, arrivals, node, shutting, closed, db, outages, known>>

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
    /\ UNCHANGED <<committed, chain, arrivals, before, node, shutting, closed, dbVars>>

InChain(s) == s \in Range(chain[ProjectOf(s)])

\* What an append of the batch adds. An event keeps its id over every try, so an entry that is there
\* already is not added again.
ToAppend == IF "eventIds" \in Guards THEN SelectSeq(batch, LAMBDA s: ~InChain(s)) ELSE batch

\* store.AppendAuditEvents: every entry of the batch in one transaction.
Commit ==
    /\ node = "up" /\ db = "up" /\ batch # <<>> /\ ~committed
    /\ chain' = AppendAll(chain, ToAppend)
    /\ committed' = TRUE /\ known' = FALSE
    /\ UNCHANGED <<phase, queue, batch, arrivals, before, node, shutting, closed, db, outages, logged>>

\* The database goes away. A commit under way may have been stored without its answer.
GoAway(stored) ==
    /\ node = "up" /\ db = "up" /\ outages < Outages
    /\ stored => batch # <<>> /\ ~committed
    /\ db' = "away" /\ outages' = outages + 1
    /\ chain' = IF stored THEN AppendAll(chain, ToAppend) ELSE chain
    /\ UNCHANGED <<phase, queue, batch, committed, arrivals, before, node, shutting, closed, known, logged>>

ComeBack ==
    /\ db = "away"
    /\ db' = "up"
    /\ UNCHANGED <<phase, queue, batch, committed, chain, arrivals, before, node, shutting, closed, outages, known, logged>>

\* store.HoldForAuditDatabase: an append finds the database away. The committer keeps the batch.
\* Without hold it gives the batch up.
FindAway ==
    /\ node = "up" /\ db = "away" /\ batch # <<>> /\ ~committed
    /\ IF "hold" \in Guards
         THEN /\ ~known /\ known' = TRUE
              /\ UNCHANGED <<batch, phase, logged>>
         ELSE /\ batch' = <<>> /\ logged' = logged \cup Range(batch)
              /\ phase' = [s \in Streams |->
                              IF s \in Range(batch) /\ phase[s] = "queued" THEN "held" ELSE phase[s]]
              /\ UNCHANGED known
    /\ UNCHANGED <<queue, committed, chain, arrivals, before, node, shutting, closed, db, outages>>

\* The shutdown budget ran out: what is left is logged whole and counted.
BudgetOver ==
    /\ node = "up" /\ shutting /\ ~closed /\ db = "away" /\ ~committed
    /\ logged' = logged \cup Range(batch) \cup Range(queue)
    /\ phase' = [s \in Streams |-> IF phase[s] = "queued" THEN "held" ELSE phase[s]]
    /\ batch' = <<>> /\ queue' = <<>> /\ closed' = TRUE
    /\ UNCHANGED <<committed, chain, arrivals, before, node, shutting, db, outages, known>>

\* auditGroup.run: the waiters of the committed batch are released.
Release ==
    /\ node = "up" /\ committed
    /\ phase' = [s \in Streams |->
                    IF s \in Range(batch) /\ phase[s] = "queued" THEN "acked" ELSE phase[s]]
    /\ batch' = <<>> /\ committed' = FALSE
    /\ UNCHANGED <<queue, chain, arrivals, before, node, shutting, closed, dbVars>>

\* The caller's context ended while it waited. Its entry stays where it is.
Cancel(s) ==
    /\ phase[s] = "queued"
    /\ phase' = [phase EXCEPT ![s] = "gone"]
    /\ UNCHANGED <<queue, batch, committed, chain, arrivals, before, node, shutting, closed, dbVars>>

\* Serve stops the stream work after the graceful stop.
Shutdown ==
    /\ node = "up" /\ ~shutting
    /\ shutting' = TRUE
    /\ UNCHANGED <<phase, queue, batch, committed, chain, arrivals, before, node, closed, dbVars>>

\* auditGroup.run closes the queue once nothing is queued or in flight.
Close ==
    /\ node = "up" /\ shutting /\ ~closed /\ queue = <<>> /\ batch = <<>>
    /\ closed' = TRUE
    /\ UNCHANGED <<phase, queue, batch, committed, chain, arrivals, before, node, shutting, dbVars>>

\* The node dies. Waiting streams die with it; committed entries stay.
Crash ==
    /\ node = "up"
    /\ node' = "dead"
    /\ queue' = <<>> /\ batch' = <<>> /\ committed' = FALSE
    /\ phase' = [s \in Streams |-> IF phase[s] = "queued" THEN "lost" ELSE phase[s]]
    /\ UNCHANGED <<chain, arrivals, before, shutting, closed, dbVars>>

Next ==
    \/ \E s \in Streams : Submit(s) \/ SubmitFull(s) \/ Hold(s) \/ Direct(s) \/ Cancel(s)
    \/ \E stored \in BOOLEAN : GoAway(stored)
    \/ Take \/ Commit \/ FindAway \/ ComeBack \/ Release \/ Shutdown \/ BudgetOver \/ Close \/ Crash

\* The database owes nobody its return: ComeBack has no fairness.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Take) /\ WF_vars(Commit) /\ WF_vars(FindAway) /\ WF_vars(Release)
    /\ WF_vars(BudgetOver) /\ WF_vars(Close)
    /\ \A s \in Streams : WF_vars(Hold(s))

TypeOK ==
    /\ phase \in [Streams -> {"new", "queued", "acked", "held", "gone", "lost"}]
    /\ queue \in Seq(Streams) /\ batch \in Seq(Streams)
    /\ chain \in [Projects -> Seq(Streams)]
    /\ db \in {"up", "away"} /\ known \in BOOLEAN /\ logged \subseteq Streams

\* A stream counts its event as stored only after the entry is in the chain, crash or not.
AckedAreCommitted ==
    \A s \in Streams : phase[s] = "acked" => InChain(s)

\* An event leaves memory only into its chain or, whole, into the log.
NothingVanishes ==
    node = "up" =>
        \A s \in Streams : phase[s] # "new" =>
            s \in Range(queue) \cup Range(batch) \cup logged \/ InChain(s)

\* An outage alone loses no event: one is given up only when the node stops or its queue is full.
OutageLosesNothing ==
    \A s \in logged : shutting \/ Len(arrivals) >= MaxQueue

QueueIsBounded == Len(queue) <= MaxQueue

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

\* A waiting stream is released, told to go on, left, or lost with its node, also when the database
\* never comes back.
Progress ==
    \A s \in Streams : phase[s] = "queued" ~> phase[s] \in {"acked", "held", "gone", "lost"}

\* What waits in memory is stored once the database is back, unless the node stops first.
HeldAreStored ==
    \A s \in Streams :
        (s \in Range(queue) \cup Range(batch) /\ db = "up")
            ~> (InChain(s) \/ s \in logged \/ db = "away" \/ node = "dead")
=============================================================================
