------------------------------- MODULE Outbox -------------------------------
(* The event outbox and its relay, for the events of one or two aggregates   *)
(* (runs). Producers take a seq before they commit. Relays elect a leader    *)
(* with a session advisory lock, fence their passes with one row, write the  *)
(* delivery rows of a batch together in the pass transaction, one event at a *)
(* time when that fails, and publish to Redis before the commit.             *)
(* A relay can stall anywhere; the database ends its quiet session and its   *)
(* idle transaction. See README.md for what each action stands for.          *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Relays,
    MaxEvents,       \* events producers write, seq 1..MaxEvents
    MaxAttempts,     \* delivery tries before an event is given up on
    MaxFails,        \* failed deliveries (a sink row cannot be written)
    MaxRedisFails,   \* live-update publishes that fail
    MaxFaults,       \* sessions or transactions lost, and processes killed
    MaxFreezes,      \* relays that stop running, possibly for good
    Serialized,      \* producers of one aggregate hold a common row lock
    Analytics,       \* the export loop runs
    NoRow,           \* events that have no analytics row: the export only marks them
    ExportBatches,   \* "none": the export sends what it read. "written": it writes the
                     \* batch down first, and the id is the token of the insert. The
                     \* mutations "no token", "new batch" and "mark first" break that
    ExportAtPublish, \* which events the publishing pass marks exported itself:
                     \* "rowless" the ones in NoRow; the mutation "all" every one
    IdleTimeout,     \* idle_session_timeout on the leader's session
    ShareLock,       \* HoldOutboxFence uses FOR SHARE
    Watermark,       \* mutation: scan after the highest published seq
    FenceOnSession,  \* the fence is raised on the leader's own session
    FencedExport,    \* the export holds the fence while it reads and marks
    ClientBySeq,     \* a client ignores a seq lower than one it has seen
    TwoAggregates,   \* odd seqs are of one aggregate and even ones of another
    Isolation        \* what an event that cannot be written holds back:
                     \* "aggregate" it and the later ones of its aggregate;
                     \* the mutations "event" only it, "batch" every event

VARIABLES
    ev,              \* "none", "open", "committed", "rolledback", per seq
    row,             \* the columns of event_outbox the relay writes
    sinkRows,        \* webhook, notification and audit rows per event
    fence,           \* event_outbox_relay.fence
    lock,            \* holder of the leader advisory lock
    relay,           \* each relay process
    sent,            \* events Redis has carried at least once
    batches,         \* the export batch written down and not marked, the next id, the
                     \* tokens ClickHouse knows, and whether a row landed twice
    budget,          \* what is left of the failure bounds
    flags            \* history of what went wrong

vars == <<ev, row, sinkRows, fence, lock, relay, sent, batches, budget, flags>>

Seqs == 1..MaxEvents
Agg(s) == IF TwoAggregates /\ s % 2 = 0 THEN 2 ELSE 1
Same(S, s) == {u \in S : Agg(u) = Agg(s)}
\* Nothing in the actions limits takeovers; TypeOK checks that this is enough.
MaxFence == 1 + 2 * (MaxFaults + MaxFreezes)
NoOne == "noone"

Flags == {"rowOrder", "sentOrder", "firstSentOrder", "staleMark",
          "staleExport", "lateFence", "clientRegressed", "collateral"}

Fresh == [pc |-> "follow", fence |-> 0, session |-> FALSE, leads |-> FALSE,
          tx |-> "none", batch |-> {}, bad |-> {}, poison |-> 0, export |-> {},
          exportFence |-> 0, exportId |-> 0, exportPc |-> "none", frozen |-> FALSE]

NoBatch == [id |-> 0, evs |-> {}]

TypeOK ==
    /\ ev \in [Seqs -> {"none", "open", "committed", "rolledback"}]
    /\ row \in [Seqs -> [published : BOOLEAN, failed : BOOLEAN,
                         backoff : BOOLEAN, attempts : 0..MaxAttempts,
                         exported : BOOLEAN, chRow : BOOLEAN]]
    /\ sinkRows \in [Seqs -> 0..2]
    /\ fence \in 0..MaxFence
    /\ lock \in Relays \cup {NoOne}
    /\ \A r \in Relays :
          /\ relay[r].pc \in {"follow", "fencing", "idle", "held", "listed",
                              "apart", "delivered", "sent"}
          /\ relay[r].tx \in {"none", "open", "dead"}
          /\ relay[r].batch \subseteq Seqs
          /\ relay[r].bad \subseteq Seqs
          /\ relay[r].poison \in Seqs \cup {0}
          /\ relay[r].export \subseteq Seqs
          /\ relay[r].exportFence \in 0..MaxFence
          /\ relay[r].exportPc \in {"none", "insert", "mark"}
    /\ batches.open.evs \subseteq Seqs /\ batches.twice \in BOOLEAN
    /\ sent \subseteq Seqs
    /\ flags \subseteq Flags

Init ==
    /\ ev = [s \in Seqs |-> "none"]
    /\ row = [s \in Seqs |-> [published |-> FALSE, failed |-> FALSE,
                              backoff |-> FALSE, attempts |-> 0,
                              exported |-> FALSE, chRow |-> FALSE]]
    /\ sinkRows = [s \in Seqs |-> 0]
    /\ fence = 0
    /\ lock = NoOne
    /\ relay = [r \in Relays |-> Fresh]
    /\ sent = {}
    /\ batches = [open |-> NoBatch, next |-> 1, landed |-> {}, twice |-> FALSE]
    /\ budget = [fails |-> MaxFails, redis |-> MaxRedisFails,
                 faults |-> MaxFaults, freezes |-> MaxFreezes]
    /\ flags = {}

---------------------------------------------------------------------------
(* Producers: InsertOutboxEvents or a capture trigger, then the end of the  *)
(* producer's transaction.                                                  *)

\* seq is an identity column: taken at insert, in order, before commit.
Insert(s) ==
    /\ ev[s] = "none"
    /\ \A u \in Seqs : u < s => ev[u] # "none"
    /\ Serialized => \A u \in Same(Seqs, s) : ev[u] # "open"
    /\ ev' = [ev EXCEPT ![s] = "open"]
    /\ UNCHANGED <<row, sinkRows, fence, lock, relay, sent, budget, flags, batches>>

End(s, how) ==
    /\ ev[s] = "open"
    /\ ev' = [ev EXCEPT ![s] = how]
    /\ UNCHANGED <<row, sinkRows, fence, lock, relay, sent, budget, flags, batches>>

---------------------------------------------------------------------------
(* Election. *)

Running(r) == ~relay[r].frozen

\* TryLead: pg_try_advisory_lock on the listener session.
TryLead(r) ==
    /\ Running(r) /\ relay[r].pc = "follow" /\ lock = NoOne
    /\ lock' = r
    /\ relay' = [relay EXCEPT ![r].pc = "fencing", ![r].session = TRUE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags, batches>>

\* Passes that hold the fence row FOR SHARE.
Holders ==
    {r \in Relays : relay[r].tx = "open" /\ ShareLock}

\* OutboxListener.TakeFence: UPDATE of the fence row waits for every FOR SHARE
\* holder. It runs on the session that holds the leader lock, so a session that
\* is gone raises nothing. The mutation runs it on a pool connection.
TakeFence(r) ==
    /\ Running(r) /\ relay[r].pc = "fencing" /\ Holders = {}
    /\ FenceOnSession => relay[r].session
    /\ flags' = IF lock # r /\ lock # NoOne THEN flags \cup {"lateFence"} ELSE flags
    /\ fence' = fence + 1
    /\ relay' = [relay EXCEPT ![r].pc = "idle", ![r].fence = fence + 1,
                              ![r].leads = TRUE]
    /\ UNCHANGED <<ev, row, sinkRows, lock, sent, budget, batches>>

\* The session ends: Relay.session returns and starts over.
Leave(r) ==
    \* The export goroutine goes on with the batch it already read.
    /\ relay' = [relay EXCEPT ![r] =
                    [Fresh EXCEPT !.export = relay[r].export,
                                  !.exportFence = relay[r].exportFence,
                                  !.exportId = relay[r].exportId,
                                  !.exportPc = relay[r].exportPc]]
    /\ lock' = IF lock = r THEN NoOne ELSE lock

\* TakeFence, Wait or Keepalive finds the session gone.
Notice(r) ==
    /\ Running(r) /\ ~relay[r].session
    /\ \/ relay[r].pc = "idle"
       \/ relay[r].pc = "fencing" /\ FenceOnSession
    /\ Leave(r)
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags, batches>>

---------------------------------------------------------------------------
(* One pass. *)

\* ListPendingOutboxEvents
Highest(S) == IF S = {} THEN 0 ELSE CHOOSE s \in S : \A u \in S : u <= s

Waiting(s) == ev[s] = "committed" /\ ~row[s].published /\ ~row[s].failed

Pending ==
    {s \in Seqs :
        /\ Waiting(s)
        /\ ~row[s].backoff
        /\ \A u \in Same(Seqs, s) : (u < s /\ Waiting(u)) => ~row[u].backoff
        /\ Watermark => s > Highest({u \in Seqs : row[u].published})}

\* HoldOutboxFence: errFenced ends the session.
Hold(r) ==
    /\ Running(r) /\ relay[r].pc = "idle" /\ Pending # {}
    /\ IF relay[r].fence = fence
       THEN /\ relay' = [relay EXCEPT ![r].pc = "held", ![r].tx = "open"]
            /\ UNCHANGED lock
       ELSE Leave(r)
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags, batches>>

List(r) ==
    /\ Running(r) /\ relay[r].pc = "held" /\ relay[r].tx = "open"
    /\ relay' = [relay EXCEPT ![r].pc = "listed", ![r].batch = Pending]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags, batches>>

\* The database ended the transaction: the next statement fails.
Abort(r) ==
    /\ Running(r) /\ relay[r].pc \in {"held", "listed", "apart"}
    /\ relay[r].tx = "dead"
    /\ relay' = [relay EXCEPT ![r].pc = "idle", ![r].tx = "none",
                              ![r].batch = {}, ![r].poison = 0]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags, batches>>

\* settle and deliver: the rows of the whole pass, or the notes of what a sink is
\* owed. Everything goes in, or it does not: because of one event that fails, or
\* for a reason that no single event carries (0).
Bulk(r) ==
    /\ Running(r) /\ relay[r].pc = "listed" /\ relay[r].tx = "open"
    /\ \/ /\ relay' = [relay EXCEPT ![r].pc = "delivered"]
          /\ UNCHANGED budget
       \/ /\ budget.fails > 0 /\ relay[r].batch # {}
          /\ budget' = [budget EXCEPT !.fails = @ - 1]
          /\ \E f \in relay[r].batch \cup {0} :
                relay' = [relay EXCEPT ![r].pc = "apart", ![r].poison = f]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags, batches>>

\* The events that wait for the one that cannot be written, itself included.
Behind(S, f) == IF f = 0 THEN {} ELSE {s \in Same(S, f) : s >= f}

\* An event that fails and the ones behind it stay out of the pass. `batch` keeps
\* the events that were delivered and `bad` the ones that count an attempt.
Fallback(r) ==
    /\ Running(r) /\ relay[r].pc = "apart" /\ relay[r].tx = "open"
    /\ LET b == relay[r].batch
           f == relay[r].poison
           poisoned == {f} \ {0}
           ok == CASE Isolation = "aggregate" -> b \ Behind(b, f)
                   [] Isolation = "event" -> b \ poisoned
                   [] Isolation = "batch" -> {}
           bad == IF Isolation = "batch" THEN b ELSE poisoned
       IN
       /\ relay' = [relay EXCEPT ![r].pc = "delivered", ![r].batch = ok,
                                 ![r].bad = bad, ![r].poison = 0]
       /\ flags' = IF bad \ poisoned # {} \/ (b \ ok) \ Behind(b, f) # {}
                   THEN flags \cup {"collateral"} ELSE flags
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, batches>>

\* A client connected all along has seen what Redis carried. By seq it applies an
\* event that is not older than any of those; by id alone, any it has not seen.
Applies(s) == IF ClientBySeq THEN s >= Highest(Same(sent, s)) ELSE s \notin sent

\* broadcast: Redis, in seq order, before the commit. It uses no database
\* connection, so it happens even when the transaction is already gone. A
\* failure is logged and the events are marked all the same.
Broadcast(r) ==
    /\ Running(r) /\ relay[r].pc = "delivered"
    /\ \/ LET b == relay[r].batch IN
          /\ sent' = sent \cup b
          /\ flags' = flags
               \cup (IF \E s \in b : \E u \in Same(sent \ b, s) : u > s
                     THEN {"sentOrder"} ELSE {})
               \cup (IF \E s \in b \ sent : \E u \in Same(sent, s) : u > s
                     THEN {"firstSentOrder"} ELSE {})
               \cup (IF \E s \in b : Applies(s) /\ \E u \in Same(sent, s) : u > s
                     THEN {"clientRegressed"} ELSE {})
          /\ UNCHANGED budget
       \/ /\ relay[r].batch # {} /\ budget.redis > 0
          /\ budget' = [budget EXCEPT !.redis = @ - 1]
          /\ UNCHANGED <<sent, flags>>
    /\ relay' = [relay EXCEPT ![r].pc = "sent"]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, batches>>

\* MarkOutboxEvents sets exported_at in the same statement for an event whose
\* export would write nothing (events.exportsNothing). An event with a row is left
\* for the export loop, which inserts the row first.
MarkedAtPublish(s) ==
    CASE ExportAtPublish = "rowless" -> s \in NoRow
      [] ExportAtPublish = "all" -> TRUE
      [] OTHER -> FALSE

\* MarkOutboxEvents and COMMIT. A dead transaction writes nothing.
Commit(r) ==
    /\ Running(r) /\ relay[r].pc = "sent"
    /\ LET ok == relay[r].batch
           bad == relay[r].bad
       IN
       IF relay[r].tx = "open"
       THEN /\ row' = [s \in Seqs |->
                  IF s \in ok
                  THEN [row[s] EXCEPT !.published = TRUE, !.backoff = FALSE,
                                      !.exported = @ \/ (Analytics /\ MarkedAtPublish(s))]
                  ELSE IF s \in bad
                  THEN [row[s] EXCEPT
                          !.attempts = IF @ < MaxAttempts THEN @ + 1 ELSE @,
                          !.failed = row[s].attempts + 1 >= MaxAttempts,
                          !.backoff = row[s].attempts + 1 < MaxAttempts]
                  ELSE row[s]]
            /\ sinkRows' = [s \in Seqs |->
                  IF s \in ok /\ sinkRows[s] < 2 THEN sinkRows[s] + 1
                  ELSE sinkRows[s]]
            /\ flags' = flags
                  \cup (IF \E s \in ok : \E u \in Same(Seqs \ ok, s) :
                              u > s /\ sinkRows[u] > 0
                        THEN {"rowOrder"} ELSE {})
                  \cup (IF relay[r].fence # fence /\ (ok # {} \/ bad # {})
                        THEN {"staleMark"} ELSE {})
       ELSE UNCHANGED <<row, sinkRows, flags>>
    /\ relay' = [relay EXCEPT ![r].pc = "idle", ![r].tx = "none",
                              ![r].batch = {}, ![r].bad = {}]
    /\ UNCHANGED <<ev, fence, lock, sent, budget, batches>>

BackoffElapses(s) ==
    /\ row[s].backoff
    /\ row' = [row EXCEPT ![s].backoff = FALSE]
    /\ UNCHANGED <<ev, sinkRows, fence, lock, relay, sent, budget, flags, batches>>

---------------------------------------------------------------------------
(* The analytics export loop: its own goroutine, which works while the      *)
(* node leads, with the fence it led with when it read its batch.           *)

Unexported == {s \in Seqs : row[s].published /\ ~row[s].exported}

\* The reading transaction of exportPass. HoldOutboxFence refuses a replaced
\* relay before it inserts.
ExportRead(r) ==
    /\ ExportBatches = "none"
    /\ Analytics /\ Running(r) /\ relay[r].leads
    /\ FencedExport => relay[r].fence = fence
    /\ relay[r].export = {} /\ Unexported # {}
    /\ relay' = [relay EXCEPT ![r].export = Unexported,
                              ![r].exportFence = relay[r].fence]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags, batches>>

\* ClickHouse insert, then MarkOutboxExported in a second transaction that holds
\* the fence: a relay replaced since the read marks nothing.
ExportMark(r) ==
    /\ ExportBatches = "none"
    /\ Running(r) /\ relay[r].export # {}
    /\ LET stale == relay[r].exportFence # fence
           refused == stale /\ FencedExport
       IN
       \* The insert is outside any transaction, so a refused mark leaves its row.
       /\ row' = [s \in Seqs |->
                    IF s \in relay[r].export
                    THEN [row[s] EXCEPT !.chRow = @ \/ s \notin NoRow,
                                        !.exported = @ \/ ~refused]
                    ELSE row[s]]
       /\ flags' = IF stale /\ ~refused
                   THEN flags \cup {"staleExport"} ELSE flags
    /\ relay' = [relay EXCEPT ![r].export = {}, ![r].exportFence = 0]
    /\ UNCHANGED <<ev, sinkRows, fence, lock, sent, budget, batches>>

---------------------------------------------------------------------------
(* The same loop when it writes a batch down before it sends it. One batch  *)
(* is open at a time. How many tokens ClickHouse must remember, and the     *)
(* pages of the timelines, are in specs/timeline-export.                    *)

\* One transaction that holds the fence: the batch that is open, or a new one.
BatchRead(r) ==
    /\ ExportBatches # "none"
    /\ Analytics /\ Running(r) /\ relay[r].leads /\ relay[r].fence = fence
    /\ relay[r].exportPc = "none"
    /\ LET open == batches.open
           fresh == [id |-> batches.next, evs |-> Unexported]
           b == IF open.id = 0 \/ ExportBatches = "new batch" THEN fresh ELSE open
       IN /\ b.evs # {}
          /\ batches' = [batches EXCEPT !.open = b,
                                        !.next = IF b.id = @ THEN @ + 1 ELSE @]
          /\ relay' = [relay EXCEPT ![r].export = b.evs, ![r].exportId = b.id,
                                    ![r].exportFence = relay[r].fence,
                                    ![r].exportPc = IF ExportBatches = "mark first"
                                                    THEN "mark" ELSE "insert"]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags>>

Dropped(r) == [relay EXCEPT ![r].export = {}, ![r].exportId = 0, ![r].exportFence = 0,
                            ![r].exportPc = "none"]

\* The insert, outside any transaction: a replaced relay can still do it. A known
\* token changes nothing. An answer that is an error or is lost gives up the pass,
\* whether the rows landed or not.
BatchInsert(r) ==
    /\ Running(r) /\ relay[r].exportPc = "insert"
    /\ LET id == relay[r].exportId
           known == ExportBatches # "no token" /\ id \in batches.landed
           rows == relay[r].export \ NoRow
           Lands == /\ row' = [s \in Seqs |-> IF s \in rows /\ ~known
                                              THEN [row[s] EXCEPT !.chRow = TRUE] ELSE row[s]]
                    /\ batches' = [batches EXCEPT !.landed = @ \cup {id},
                          !.twice = @ \/ (~known /\ \E s \in rows : row[s].chRow)]
       IN \/ /\ Lands
             /\ relay' = IF ExportBatches = "mark first" THEN Dropped(r)
                         ELSE [relay EXCEPT ![r].exportPc = "mark"]
             /\ UNCHANGED budget
          \/ /\ budget.faults > 0
             /\ budget' = [budget EXCEPT !.faults = @ - 1]
             /\ relay' = Dropped(r)
             /\ Lands \/ UNCHANGED <<row, batches>>
    /\ UNCHANGED <<ev, sinkRows, fence, lock, sent, flags>>

\* The marks and the end of the batch, in one transaction that holds the fence.
BatchMark(r) ==
    /\ Running(r) /\ relay[r].exportPc = "mark"
    /\ IF relay[r].exportFence # fence
       THEN relay' = Dropped(r) /\ UNCHANGED <<row, batches>>
       ELSE /\ row' = [s \in Seqs |-> IF s \in relay[r].export
                                      THEN [row[s] EXCEPT !.exported = TRUE] ELSE row[s]]
            /\ batches' = [batches EXCEPT !.open = NoBatch]
            /\ relay' = IF ExportBatches = "mark first"
                        THEN [relay EXCEPT ![r].exportPc = "insert"] ELSE Dropped(r)
    /\ UNCHANGED <<ev, sinkRows, fence, lock, sent, budget, flags>>

---------------------------------------------------------------------------
(* Failures. A frozen relay takes no step until it thaws, if it ever does; *)
(* the database's timeouts are what lets the others go on.                 *)

Spend(r) ==
    IF relay[r].frozen THEN UNCHANGED budget
    ELSE /\ budget.faults > 0
         /\ budget' = [budget EXCEPT !.faults = @ - 1]

\* idle_session_timeout, or a lost connection: the lock goes with the session.
SessionEnds(r) ==
    /\ relay[r].session
    /\ relay[r].frozen => IdleTimeout
    /\ Spend(r)
    /\ lock' = IF lock = r THEN NoOne ELSE lock
    /\ relay' = [relay EXCEPT ![r].session = FALSE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, flags, batches>>

\* idle_in_transaction_session_timeout, or a lost pool connection.
TxEnds(r) ==
    /\ relay[r].tx = "open"
    /\ Spend(r)
    /\ relay' = [relay EXCEPT ![r].tx = "dead"]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags, batches>>

Crash(r) ==
    /\ budget.faults > 0
    /\ budget' = [budget EXCEPT !.faults = @ - 1]
    /\ relay' = [relay EXCEPT ![r] = Fresh]
    /\ lock' = IF lock = r THEN NoOne ELSE lock
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, flags, batches>>

Freeze(r) ==
    /\ Running(r) /\ budget.freezes > 0
    /\ budget' = [budget EXCEPT !.freezes = @ - 1]
    /\ relay' = [relay EXCEPT ![r].frozen = TRUE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags, batches>>

Thaw(r) ==
    /\ relay[r].frozen
    /\ relay' = [relay EXCEPT ![r].frozen = FALSE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags, batches>>

---------------------------------------------------------------------------

PassStep(r) ==
    \/ Hold(r) \/ List(r) \/ Abort(r) \/ Bulk(r) \/ Fallback(r)
    \/ Broadcast(r) \/ Commit(r)

Next ==
    \/ \E s \in Seqs :
          \/ Insert(s) \/ End(s, "committed") \/ End(s, "rolledback")
          \/ BackoffElapses(s)
    \/ \E r \in Relays :
          \/ TryLead(r) \/ TakeFence(r) \/ Notice(r) \/ PassStep(r)
          \/ ExportRead(r) \/ ExportMark(r)
          \/ BatchRead(r) \/ BatchInsert(r) \/ BatchMark(r)
          \/ SessionEnds(r) \/ TxEnds(r) \/ Crash(r) \/ Freeze(r) \/ Thaw(r)

Fairness ==
    /\ \A s \in Seqs :
          WF_vars(End(s, "committed") \/ End(s, "rolledback"))
          /\ WF_vars(BackoffElapses(s))
    /\ \A r \in Relays :
          /\ SF_vars(TryLead(r))
          /\ SF_vars(TakeFence(r))
          /\ WF_vars(Notice(r))
          /\ SF_vars(PassStep(r))
          /\ WF_vars(ExportRead(r))
          /\ WF_vars(ExportMark(r))
          /\ WF_vars(BatchRead(r)) /\ WF_vars(BatchInsert(r)) /\ WF_vars(BatchMark(r))
          \* The database times out what a frozen relay left behind.
          /\ WF_vars(relay[r].frozen /\ SessionEnds(r))
          /\ WF_vars(relay[r].frozen /\ TxEnds(r))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
(* The promises. *)

\* A rolled back or still open transaction yields no event anywhere.
NothingFromUncommitted ==
    \A s \in Seqs : ev[s] # "committed" =>
        sinkRows[s] = 0 /\ s \notin sent /\ ~row[s].published

\* Delivery rows commit with the publication mark: exactly one set.
RowsExactlyOnce ==
    \A s \in Seqs : sinkRows[s] <= 1 /\ (row[s].published <=> sinkRows[s] = 1)

\* Delivery rows of one aggregate are written in seq order.
RowsInOrder == "rowOrder" \notin flags

\* An event that cannot be written holds back itself and the later events of its
\* aggregate, and is the only one that counts an attempt.
FailureIsolated == "collateral" \notin flags

\* A relay that was fenced off marks nothing in a pass.
FencedPassWritesNothing == "staleMark" \notin flags

\* A relay that was fenced off writes nothing to the database at all.
FencedRelayWritesNothing ==
    "staleMark" \notin flags /\ "staleExport" \notin flags

\* A relay that another one has replaced does not raise the fence over it.
SuccessorKeepsFence == "lateFence" \notin flags

\* No older event is sent to Redis after a newer one.
SentInOrder == "sentOrder" \notin flags

\* The same for a client that drops event ids it has already seen.
FirstSentInOrder == "firstSentOrder" \notin flags

\* A client connected all along never applies an older state over a newer one.
ClientNeverGoesBack == "clientRegressed" \notin flags

\* An event marked exported has its analytics row, or has none to write.
ExportedHasRow ==
    \A s \in Seqs : row[s].exported => s \in NoRow \/ row[s].chRow

\* With batches that are written down, no analytics row is in ClickHouse twice.
ExportedOnce == ~batches.twice

\* Every committed event reaches the delivery rows, and analytics.
EveryEventDelivered ==
    <>[](\A s \in Seqs : ev[s] = "committed" =>
            sinkRows[s] = 1 /\ (Analytics => row[s].exported
                                              /\ (s \in NoRow \/ row[s].chRow)))

\* Every committed event is sent to Redis.
EveryEventSent == <>[](\A s \in Seqs : ev[s] = "committed" => s \in sent)

=============================================================================
