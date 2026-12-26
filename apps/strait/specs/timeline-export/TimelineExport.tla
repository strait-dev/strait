--------------------------- MODULE TimelineExport ---------------------------
(* One batch of the relay's analytics export: the run rows, then the timeline *)
(* rows of the same runs read in pages ordered by run, each run's event       *)
(* marked once its last row is in. The fence and the leader election are in   *)
(* specs/outbox.                                                             *)
(* With Written the export writes each batch down before it sends it, and    *)
(* the id of the batch is the token ClickHouse drops a repeat by. That part  *)
(* has several relays, so an old leader can wake up late.                    *)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    PageSize,          \* timeline rows read and inserted at a time
    MaxFaults,         \* outages and crashes
    Refused,           \* runs whose timeline rows ClickHouse refuses
    MarkAtPageEnd,     \* mutation: mark the run a full page ends inside
    ResumeFromCursor,  \* mutation: advance on read, and keep the cursor
    Written,           \* batches are written down, with a token and several relays
    Relays,            \* the relays, with Written
    Window,            \* tokens ClickHouse remembers for each table, the newest ones
    Late,              \* inserts of others a send may be overtaken by before it is dropped
    Midnights,         \* times the day changes
    Mutation           \* what is broken with Written, or "none"

Runs == 1..3
Rows == 1..5
Owner(p) == IF p <= 3 THEN 1 ELSE IF p = 4 THEN 2 ELSE 3

VARIABLES phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults

\* Used with Written only.
VARIABLES
    fence,     \* event_outbox_relay.fence
    relay,     \* each relay's copy of the batch and how far it got with it
    batch,     \* the batch that is written down and not marked, or NoBatch
    nextId,
    tokens,    \* for each table, the tokens ClickHouse remembers, oldest first
    twice,     \* rows ClickHouse holds twice
    day        \* the day of the clock

wvars == <<fence, relay, batch, nextId, tokens, twice, day>>
vars == <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults, wvars>>

NoBatch == [id |-> 0, kind |-> "none", rows |-> {}, last |-> FALSE, day |-> 0]
Off == [pc |-> "off", fence |-> 0, b |-> NoBatch, left |-> {}, refused |-> {}, age |-> 0]

Init ==
    /\ fence = 0 /\ relay = [r \in Relays |-> Off] /\ batch = NoBatch /\ nextId = 1
    /\ tokens = [k \in {"runs", "lines"} |-> <<>>] /\ twice = {} /\ day = 0
    /\ phase = "idle" /\ cursor = 0 /\ page = {}
    /\ stored = {} /\ summaries = {} /\ refusedSeen = {} /\ dead = {}
    /\ exported = {} /\ faults = 0

TypeOK ==
    /\ phase \in {"idle", "summaries", "read", "insert", "mark"}
    /\ cursor \in 0..5 /\ page \subseteq Rows /\ stored \subseteq Rows
    /\ summaries \subseteq Runs /\ refusedSeen \subseteq Runs /\ dead \subseteq Runs
    /\ exported \subseteq Runs /\ faults \in 0..MaxFaults
    /\ fence \in 0..(MaxFaults + 1) /\ day \in 0..Midnights
    /\ \A r \in Relays : relay[r].pc \in {"off", "ready", "send", "apart", "mark"}

\* exportPass reads the events still unexported while it holds the fence.
Start ==
    /\ phase = "idle" /\ exported # Runs
    /\ phase' = "summaries"
    /\ cursor' = IF ResumeFromCursor THEN cursor ELSE 0
    /\ refusedSeen' = IF ResumeFromCursor THEN refusedSeen ELSE {}
    /\ UNCHANGED <<page, stored, summaries, dead, exported, faults>>

\* send, in export.go, of the run rows.
InsertSummaries ==
    /\ phase = "summaries"
    /\ summaries' = summaries \cup (Runs \ exported)
    /\ phase' = "read"
    /\ UNCHANGED <<cursor, page, stored, refusedSeen, dead, exported, faults>>

Ahead == {p \in Rows : p > cursor /\ Owner(p) \notin exported}
NextPage == {p \in Ahead : Cardinality({q \in Ahead : q <= p}) <= PageSize}
Max(s) == CHOOSE x \in s : \A y \in s : y <= x

\* ListOutboxRunEvents after the cursor.
ReadPage ==
    /\ phase = "read"
    /\ phase' = "insert"
    /\ page' = NextPage
    /\ cursor' = IF ResumeFromCursor /\ NextPage # {} THEN Max(NextPage) ELSE cursor
    /\ UNCHANGED <<stored, summaries, refusedSeen, dead, exported, faults>>

\* send, in export.go, of one page: a refused run's rows are set aside for
\* event_export_dead, the others are inserted.
InsertPage ==
    /\ phase = "insert"
    /\ stored' = stored \cup {p \in page : Owner(p) \notin Refused}
    /\ refusedSeen' = refusedSeen \cup ({Owner(p) : p \in page} \cap Refused)
    /\ phase' = "mark"
    /\ UNCHANGED <<cursor, page, summaries, dead, exported, faults>>

\* closeBatch, in one fenced transaction: a short page ends every timeline, a
\* full one ends those of the runs ordered before its last row.
Mark ==
    /\ phase = "mark"
    /\ LET short == Cardinality(page) < PageSize
           complete == IF short THEN Runs
                       ELSE {r \in Runs : IF MarkAtPageEnd THEN r <= Owner(Max(page))
                                                           ELSE r < Owner(Max(page))}
       IN /\ exported' = exported \cup complete
          /\ dead' = dead \cup refusedSeen
          /\ phase' = IF short THEN "idle" ELSE "read"
    /\ cursor' = IF page = {} THEN cursor ELSE Max(page)
    /\ page' = {}
    /\ UNCHANGED <<stored, summaries, refusedSeen, faults>>

\* An insert, a read or a mark that fails, or the process dying: the pass is given
\* up. What was marked stays marked, and rows already in ClickHouse stay there.
Fault ==
    /\ phase # "idle" /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ phase' = "idle" /\ page' = {}
    /\ UNCHANGED <<cursor, stored, summaries, refusedSeen, dead, exported>>

---------------------------------------------------------------------------
(* The export with batches that are written down. A relay takes the fence,   *)
(* writes the next batch down (its rows, and the day its rows belong to),    *)
(* sends it with its id as the token, and marks it. Only then is the next    *)
(* batch cut. `phase` and `cursor` say what is cut next and are stored with  *)
(* the mark.                                                                 *)

Leads(r) == relay[r].pc # "off" /\ relay[r].fence = fence

\* Taking over from a relay that still runs costs a fault: it lost its session
\* and does not know it. It goes on from where it was, at any later time.
Lead(r) ==
    /\ relay[r].pc = "off"
    /\ IF \E q \in Relays : Leads(q)
       THEN faults < MaxFaults /\ faults' = faults + 1
       ELSE UNCHANGED faults
    /\ fence' = fence + 1
    /\ relay' = [relay EXCEPT ![r] = [Off EXCEPT !.pc = "ready", !.fence = fence + 1]]
    /\ cursor' = IF Mutation = "lost place" THEN 0 ELSE cursor
    /\ UNCHANGED <<phase, page, stored, summaries, refusedSeen, dead, exported>>
    /\ UNCHANGED <<batch, nextId, tokens, twice, day>>

\* What a relay does with the batch it has in hand.
Take(r, b) ==
    relay' = [relay EXCEPT ![r].b = b, ![r].left = {}, ![r].refused = {}, ![r].age = 0,
                           ![r].pc = IF b.rows = {} \/ Mutation = "mark first" THEN "mark" ELSE "send"]

\* One transaction that holds the fence: read the rows and write the batch down.
WriteDown(r) ==
    /\ Leads(r) /\ relay[r].pc = "ready" /\ batch = NoBatch /\ exported # Runs
    /\ LET b == IF phase = "idle"
                THEN [id |-> nextId, kind |-> "runs", rows |-> Runs \ exported,
                      last |-> FALSE, day |-> day]
                ELSE [id |-> nextId, kind |-> "lines", rows |-> NextPage,
                      last |-> Cardinality(NextPage) < PageSize, day |-> day]
       IN batch' = b /\ Take(r, b)
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>
    /\ UNCHANGED <<fence, tokens, twice, day>>

\* A batch that is written down and not marked is sent again as it is.
PickUp(r) ==
    /\ Leads(r) /\ relay[r].pc = "ready" /\ batch # NoBatch
    /\ IF Mutation = "new batch"
       THEN LET b == [batch EXCEPT !.id = nextId] IN
            batch' = b /\ Take(r, b) /\ nextId' = nextId + 1
       ELSE Take(r, batch) /\ UNCHANGED <<batch, nextId>>
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>
    /\ UNCHANGED <<fence, tokens, twice, day>>

RunOf(kind, x) == IF kind = "runs" THEN x ELSE Owner(x)
RunsIn(b) == {RunOf(b.kind, x) : x \in b.rows}
RefusedIn(b) == IF b.kind = "lines" THEN RunsIn(b) \cap Refused ELSE {}
In(seq, x) == \E i \in DOMAIN seq : seq[i] = x
Newest(seq) == IF Len(seq) <= Window THEN seq ELSE SubSeq(seq, Len(seq) - Window + 1, Len(seq))

\* ClickHouse takes an insert of `rows` with the token of part `part` of the batch
\* (0 is the whole batch). It looks for the token among those of the table and the
\* day partition the rows go to.
Known(b, part) ==
    Mutation # "no token"
    /\ In(tokens[b.kind], <<b.id, part, IF Mutation = "day of the clock" THEN day ELSE b.day>>)

Land(b, part, rows) ==
    IF Known(b, part)
    THEN UNCHANGED <<stored, summaries, tokens, twice>>
    ELSE /\ tokens' = [tokens EXCEPT ![b.kind] = Newest(Append(@,
                <<b.id, part, IF Mutation = "day of the clock" THEN day ELSE b.day>>))]
         /\ stored' = IF b.kind = "lines" THEN stored \cup rows ELSE stored
         /\ summaries' = IF b.kind = "runs" THEN summaries \cup rows ELSE summaries
         /\ twice' = twice \cup {<<b.kind, x>> : x \in rows \cap
                                   (IF b.kind = "runs" THEN summaries ELSE stored)}

\* Every other relay in the middle of a send to that table is now one insert later.
\* It is counted only up to the bound it is compared with.
Aged(r, kind, landed) ==
    [q \in Relays |->
        IF q # r /\ landed /\ relay[q].b.kind = kind /\ relay[q].pc \in {"send", "apart"}
              /\ relay[q].age <= Late
        THEN [relay[q] EXCEPT !.age = @ + 1] ELSE relay[q]]

InTime(r) == relay[r].age <= Late
AfterInsert == IF Mutation = "mark first" THEN "ready" ELSE "mark"

\* The insert of the whole batch. No transaction covers it, so a relay that was
\* replaced can still do it. It lands and is answered; or the store refuses it for
\* what is in it; or the answer is an error or is lost, and nothing says whether it
\* landed: the batch is then sent again as a whole, never in parts.
Send(r) ==
    /\ relay[r].pc = "send" /\ InTime(r)
    /\ LET b == relay[r].b
           new == ~Known(b, 0)
           unsure == IF Mutation = "split on doubt" THEN [pc |-> "apart", left |-> RunsIn(b)]
                                                    ELSE [pc |-> "ready", left |-> {}]
       IN \/ /\ RefusedIn(b) # {}
             /\ relay' = [relay EXCEPT ![r].pc = "apart", ![r].left = RunsIn(b)]
             /\ UNCHANGED <<stored, summaries, tokens, twice, faults>>
          \/ /\ RefusedIn(b) = {}
             /\ Land(b, 0, b.rows)
             /\ relay' = [Aged(r, b.kind, new) EXCEPT ![r].pc = AfterInsert]
             /\ UNCHANGED faults
          \/ /\ RefusedIn(b) = {} /\ faults < MaxFaults
             /\ Land(b, 0, b.rows)
             /\ relay' = [Aged(r, b.kind, new) EXCEPT ![r].pc = unsure.pc, ![r].left = unsure.left]
             /\ faults' = faults + 1
          \/ /\ faults < MaxFaults
             /\ relay' = [relay EXCEPT ![r].pc = unsure.pc, ![r].left = unsure.left]
             /\ faults' = faults + 1
             /\ UNCHANGED <<stored, summaries, tokens, twice>>
    /\ UNCHANGED <<phase, cursor, page, refusedSeen, dead, exported>>
    /\ UNCHANGED <<fence, batch, nextId, day>>

\* After a refusal the rows go run by run, each run with a token of its own, to find
\* the one the store refuses.
SendApart(r) ==
    /\ relay[r].pc = "apart" /\ InTime(r)
    /\ LET b == relay[r].b
           run == CHOOSE x \in relay[r].left : \A y \in relay[r].left : x <= y
           rest == relay[r].left \ {run}
           done == IF rest = {} THEN AfterInsert ELSE "apart"
           rows == {x \in b.rows : RunOf(b.kind, x) = run}
       IN \/ /\ run \in RefusedIn(b)
             /\ relay' = [relay EXCEPT ![r].left = rest, ![r].pc = done, ![r].refused = @ \cup {run}]
             /\ UNCHANGED <<stored, summaries, tokens, twice, faults>>
          \/ /\ run \notin RefusedIn(b)
             /\ Land(b, run, rows)
             /\ \/ /\ relay' = [Aged(r, b.kind, ~Known(b, run)) EXCEPT ![r].left = rest, ![r].pc = done]
                   /\ UNCHANGED faults
                \/ /\ faults < MaxFaults /\ faults' = faults + 1
                   /\ relay' = [Aged(r, b.kind, ~Known(b, run)) EXCEPT ![r].left = {}, ![r].pc = "ready"]
    /\ UNCHANGED <<phase, cursor, page, refusedSeen, dead, exported>>
    /\ UNCHANGED <<fence, batch, nextId, day>>

\* The time a send may take is over: it is dropped.
TooLate(r) ==
    /\ relay[r].pc \in {"send", "apart"} /\ ~InTime(r)
    /\ relay' = [relay EXCEPT ![r].pc = "ready", ![r].left = {}]
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>
    /\ UNCHANGED <<fence, batch, nextId, tokens, twice, day>>

\* closeBatch, in one transaction that holds the fence: the runs whose last row is
\* in, the runs refused, the place of the next batch, and the end of this one. A
\* relay that was replaced writes nothing and stops.
MarkBatch(r) ==
    /\ relay[r].pc = "mark"
    /\ IF ~Leads(r)
       THEN /\ relay' = [relay EXCEPT ![r] = Off]
            /\ UNCHANGED <<phase, cursor, dead, exported, batch>>
       ELSE LET b == relay[r].b
                complete == IF b.kind = "runs" THEN {}
                            ELSE IF b.last THEN Runs
                            ELSE {x \in Runs : x < Owner(Max(b.rows))}
            IN /\ exported' = exported \cup complete
               /\ dead' = dead \cup relay[r].refused
               /\ phase' = IF b.last THEN "idle" ELSE "read"
               /\ cursor' = IF b.kind = "runs" THEN 0
                            ELSE IF b.rows = {} THEN cursor ELSE Max(b.rows)
               /\ batch' = NoBatch
               /\ relay' = [relay EXCEPT ![r].pc =
                      IF Mutation = "mark first" /\ b.rows # {} THEN "send" ELSE "ready"]
    /\ UNCHANGED <<page, stored, summaries, refusedSeen, faults>>
    /\ UNCHANGED <<fence, nextId, tokens, twice, day>>

\* holdFence fails: a replaced relay stops.
Notice(r) ==
    /\ relay[r].pc = "ready" /\ ~Leads(r)
    /\ relay' = [relay EXCEPT ![r] = Off]
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>
    /\ UNCHANGED <<fence, batch, nextId, tokens, twice, day>>

Kill(r) ==
    /\ relay[r].pc # "off" /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ relay' = [relay EXCEPT ![r] = Off]
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported>>
    /\ UNCHANGED <<fence, batch, nextId, tokens, twice, day>>

Midnight ==
    /\ day < Midnights /\ day' = day + 1
    /\ UNCHANGED <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>
    /\ UNCHANGED <<fence, relay, batch, nextId, tokens, twice>>

Work(r) ==
    WriteDown(r) \/ PickUp(r) \/ Send(r) \/ SendApart(r) \/ TooLate(r) \/ MarkBatch(r)

---------------------------------------------------------------------------

Today(A) == ~Written /\ A /\ UNCHANGED wvars

Next ==
    \/ Today(Start \/ InsertSummaries \/ ReadPage \/ InsertPage \/ Mark \/ Fault)
    \/ Written /\ (Midnight \/ \E r \in Relays : Lead(r) \/ Work(r) \/ Notice(r) \/ Kill(r))

\* With Written only the leader has to make progress: an old one may sleep for good.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Today(Start)) /\ WF_vars(Today(InsertSummaries)) /\ WF_vars(Today(ReadPage))
        /\ WF_vars(Today(InsertPage)) /\ WF_vars(Today(Mark))
        /\ \A r \in Relays :
              /\ WF_vars(Written /\ Leads(r) /\ Work(r))
              /\ WF_vars(Written /\ Notice(r))
              /\ SF_vars(Written /\ (\A q \in Relays : ~Leads(q)) /\ Lead(r))

\* A marked run is whole: it has its row, and every timeline row is in ClickHouse
\* unless the run is in event_export_dead.
MarkedIsComplete ==
    \A r \in exported :
        /\ r \in summaries
        /\ \A p \in Rows : Owner(p) = r => p \in stored \/ r \in dead

\* No row is in ClickHouse twice. Only with Written.
EveryRowLandsOnce == twice = {}

EveryRunIsExported == <>(exported = Runs)
=============================================================================
