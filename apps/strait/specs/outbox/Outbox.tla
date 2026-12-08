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
    budget,          \* what is left of the failure bounds
    flags            \* history of what went wrong

vars == <<ev, row, sinkRows, fence, lock, relay, sent, budget, flags>>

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
          exportFence |-> 0, frozen |-> FALSE]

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
    /\ UNCHANGED <<row, sinkRows, fence, lock, relay, sent, budget, flags>>

End(s, how) ==
    /\ ev[s] = "open"
    /\ ev' = [ev EXCEPT ![s] = how]
    /\ UNCHANGED <<row, sinkRows, fence, lock, relay, sent, budget, flags>>

---------------------------------------------------------------------------
(* Election. *)

Running(r) == ~relay[r].frozen

\* TryLead: pg_try_advisory_lock on the listener session.
TryLead(r) ==
    /\ Running(r) /\ relay[r].pc = "follow" /\ lock = NoOne
    /\ lock' = r
    /\ relay' = [relay EXCEPT ![r].pc = "fencing", ![r].session = TRUE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags>>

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
    /\ UNCHANGED <<ev, row, sinkRows, lock, sent, budget>>

\* The session ends: Relay.session returns and starts over.
Leave(r) ==
    \* The export goroutine goes on with the batch it already read.
    /\ relay' = [relay EXCEPT ![r] =
                    [Fresh EXCEPT !.export = relay[r].export,
                                  !.exportFence = relay[r].exportFence]]
    /\ lock' = IF lock = r THEN NoOne ELSE lock

\* TakeFence, Wait or Keepalive finds the session gone.
Notice(r) ==
    /\ Running(r) /\ ~relay[r].session
    /\ \/ relay[r].pc = "idle"
       \/ relay[r].pc = "fencing" /\ FenceOnSession
    /\ Leave(r)
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags>>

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
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, budget, flags>>

List(r) ==
    /\ Running(r) /\ relay[r].pc = "held" /\ relay[r].tx = "open"
    /\ relay' = [relay EXCEPT ![r].pc = "listed", ![r].batch = Pending]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags>>

\* The database ended the transaction: the next statement fails.
Abort(r) ==
    /\ Running(r) /\ relay[r].pc \in {"held", "listed", "apart"}
    /\ relay[r].tx = "dead"
    /\ relay' = [relay EXCEPT ![r].pc = "idle", ![r].tx = "none",
                              ![r].batch = {}, ![r].poison = 0]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags>>

\* writeRows for the whole pass under one savepoint. Everything goes in, or the
\* savepoint is rolled back: because of one event that cannot be written, or for
\* a reason that no single event carries (0).
Bulk(r) ==
    /\ Running(r) /\ relay[r].pc = "listed" /\ relay[r].tx = "open"
    /\ \/ /\ relay' = [relay EXCEPT ![r].pc = "delivered"]
          /\ UNCHANGED budget
       \/ /\ budget.fails > 0 /\ relay[r].batch # {}
          /\ budget' = [budget EXCEPT !.fails = @ - 1]
          /\ \E f \in relay[r].batch \cup {0} :
                relay' = [relay EXCEPT ![r].pc = "apart", ![r].poison = f]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags>>

\* The events that wait for the one that cannot be written, itself included.
Behind(S, f) == IF f = 0 THEN {} ELSE {s \in Same(S, f) : s >= f}

\* writeApart: one event at a time, each under its own savepoint. `batch` keeps
\* the events that were written and `bad` the ones that count an attempt.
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
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget>>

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
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock>>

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
    /\ UNCHANGED <<ev, fence, lock, sent, budget>>

BackoffElapses(s) ==
    /\ row[s].backoff
    /\ row' = [row EXCEPT ![s].backoff = FALSE]
    /\ UNCHANGED <<ev, sinkRows, fence, lock, relay, sent, budget, flags>>

---------------------------------------------------------------------------
(* The analytics export loop: its own goroutine, which works while the      *)
(* node leads, with the fence it led with when it read its batch.           *)

Unexported == {s \in Seqs : row[s].published /\ ~row[s].exported}

\* The reading transaction of exportPass. HoldOutboxFence refuses a replaced
\* relay before it inserts.
ExportRead(r) ==
    /\ Analytics /\ Running(r) /\ relay[r].leads
    /\ FencedExport => relay[r].fence = fence
    /\ relay[r].export = {} /\ Unexported # {}
    /\ relay' = [relay EXCEPT ![r].export = Unexported,
                              ![r].exportFence = relay[r].fence]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags>>

\* ClickHouse insert, then MarkOutboxExported in a second transaction that holds
\* the fence: a relay replaced since the read marks nothing.
ExportMark(r) ==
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
    /\ UNCHANGED <<ev, sinkRows, fence, lock, sent, budget>>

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
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, flags>>

\* idle_in_transaction_session_timeout, or a lost pool connection.
TxEnds(r) ==
    /\ relay[r].tx = "open"
    /\ Spend(r)
    /\ relay' = [relay EXCEPT ![r].tx = "dead"]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags>>

Crash(r) ==
    /\ budget.faults > 0
    /\ budget' = [budget EXCEPT !.faults = @ - 1]
    /\ relay' = [relay EXCEPT ![r] = Fresh]
    /\ lock' = IF lock = r THEN NoOne ELSE lock
    /\ UNCHANGED <<ev, row, sinkRows, fence, sent, flags>>

Freeze(r) ==
    /\ Running(r) /\ budget.freezes > 0
    /\ budget' = [budget EXCEPT !.freezes = @ - 1]
    /\ relay' = [relay EXCEPT ![r].frozen = TRUE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, flags>>

Thaw(r) ==
    /\ relay[r].frozen
    /\ relay' = [relay EXCEPT ![r].frozen = FALSE]
    /\ UNCHANGED <<ev, row, sinkRows, fence, lock, sent, budget, flags>>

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

\* Every committed event reaches the delivery rows, and analytics.
EveryEventDelivered ==
    <>[](\A s \in Seqs : ev[s] = "committed" =>
            sinkRows[s] = 1 /\ (Analytics => row[s].exported
                                              /\ (s \in NoRow \/ row[s].chRow)))

\* Every committed event is sent to Redis.
EveryEventSent == <>[](\A s \in Seqs : ev[s] = "committed" => s \in sent)

=============================================================================
