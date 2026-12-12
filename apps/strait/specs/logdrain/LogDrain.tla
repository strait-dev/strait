------------------------------ MODULE LogDrain ------------------------------
(* One log drain's durable cursor. The outbox relay appends a row to the feed for
   each finished run; drain workers on several nodes lease the cursor, send the
   rows past it, and move it. A run here is a feed row, named by its seq. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Runs,           \* how many finished runs the relay feeds, 1..Runs by seq
    Nodes,          \* drain workers
    Poison,         \* the seqs whose content the endpoint refuses
    Faults,         \* crashes, expired leases and failed sends allowed
    Serialized,     \* relay passes insert into the feed one at a time (the fence)
    SendBeforeMove, \* the cursor moves only after the endpoint accepted the rows
    FencedWrites,   \* a node writes the cursor only while it holds the lease
    PinnedBatch,    \* the batch's upper bound is stored before the first send
    GiveUpAfter,    \* consecutive failed sends after which a lone run is given up on; 0 never
    Audited         \* a give-up is written to the project's audit record before the cursor passes

None == "none"
Seqs == 1..Runs

VARIABLES
    assigned,   \* the highest seq handed out
    open,       \* seqs inserted by a relay pass that has not committed
    feed,       \* committed feed rows
    cursor,     \* log_drain_cursors.last_seq
    pinned,     \* log_drain_cursors.batch_upto, 0 when unset
    lease,      \* the node holding the cursor, or None
    work,       \* per node: [from, upto, rows, result]
    accepted,   \* the batches the endpoint accepted, as sets of seqs
    dead,       \* seqs the cursor passed without the endpoint accepting them
    strikes,    \* log_drain_cursors.failures, capped at GiveUpAfter
    audit,      \* seqs a log_drain.runs_dropped entry names
    outlasted,  \* seqs given up on because failed sends outlasted the retries
    faults,     \* faults used so far
    regressed   \* the cursor has moved backwards

vars == <<assigned, open, feed, cursor, pinned, lease, work, accepted, dead, faults,
          regressed, strikes, audit, outlasted>>

Idle == [from |-> 0, upto |-> 0, rows |-> {}, result |-> None]

Init ==
    /\ assigned = 0
    /\ open = {}
    /\ feed = {}
    /\ cursor = 0
    /\ pinned = 0
    /\ lease = None
    /\ work = [n \in Nodes |-> Idle]
    /\ accepted = {}
    /\ dead = {}
    /\ faults = 0
    /\ regressed = FALSE
    /\ strikes = 0
    /\ audit = {}
    /\ outlasted = {}

Max(s) == CHOOSE x \in s : \A y \in s : y <= x

\* A relay pass inserts a feed row. The fence lets one pass at a time hold an
\* uncommitted insert.
Insert ==
    /\ assigned < Runs
    /\ Serialized => open = {}
    /\ assigned' = assigned + 1
    /\ open' = open \cup {assigned + 1}
    /\ UNCHANGED <<feed, cursor, pinned, lease, work, accepted, dead, faults, regressed, strikes, audit, outlasted>>

Commit(s) ==
    /\ s \in open
    /\ open' = open \ {s}
    /\ feed' = feed \cup {s}
    /\ UNCHANGED <<assigned, cursor, pinned, lease, work, accepted, dead, faults, regressed, strikes, audit, outlasted>>

MoveTo(c) ==
    /\ cursor' = c
    /\ regressed' = (regressed \/ c < cursor)

\* store.ClaimLogDrains and store.PinLogDrainBatch: take the lease and fix the
\* batch. Any prefix of the visible rows can be chosen, which covers the bound on
\* the number of events in a batch.
Claim(n) ==
    /\ work[n] = Idle
    /\ lease = None
    /\ \E s \in feed : s > cursor
    /\ \E upto \in (IF PinnedBatch /\ pinned # 0 THEN {pinned} ELSE {s \in feed : s > cursor}) :
         /\ pinned' = IF PinnedBatch THEN upto ELSE 0
         /\ work' = [work EXCEPT ![n] =
              [from |-> cursor, upto |-> upto,
               rows |-> {s \in feed : s > cursor /\ s <= upto}, result |-> None]]
         /\ IF SendBeforeMove
            THEN UNCHANGED <<cursor, regressed>>
            ELSE MoveTo(upto)
    /\ lease' = n
    /\ UNCHANGED <<assigned, open, feed, accepted, dead, faults, strikes, audit, outlasted>>

\* logdrain.Service.DrainRunEvents: the endpoint accepts the batch, refuses it
\* for its content, or the send fails in a way a repeat may fix.
Send(n) ==
    /\ work[n] # Idle
    /\ work[n].result = None
    /\ \/ /\ work[n].rows \cap Poison = {}
          /\ accepted' = accepted \cup {work[n].rows}
          /\ work' = [work EXCEPT ![n].result = "ok"]
          /\ UNCHANGED faults
       \/ /\ work[n].rows \cap Poison # {}
          /\ work' = [work EXCEPT ![n].result = "refused"]
          /\ UNCHANGED <<accepted, faults>>
       \/ /\ faults < Faults
          /\ faults' = faults + 1
          /\ work' = [work EXCEPT ![n].result = "failed"]
          /\ UNCHANGED accepted
    /\ UNCHANGED <<assigned, open, feed, cursor, pinned, lease, dead, regressed, strikes, audit, outlasted>>

Holds(n) == FencedWrites => lease = n

Min(a, b) == IF a < b THEN a ELSE b

\* Worker.settle: a server error that outlasts the backoff may be one run's doing, so the batch
\* is split, and a lone run is given up on.
Stuck(n) ==
    /\ work[n].result = "failed"
    /\ GiveUpAfter > 0
    /\ strikes + 1 >= GiveUpAfter

Lone(n) == Cardinality(work[n].rows) = 1

\* The endpoint refused a lone run's content, or kept failing it: the run is given up on.
GivesUp(n) == Lone(n) /\ (work[n].result = "refused" \/ Stuck(n))

\* Worker.recordDead: RecordLogDrainDead appends the entry before AdvanceLogDrain passes the runs.
\* It does not hold the lease, so a node that lost it records too and the entry can be written
\* twice; the set cannot show that.
Audit(n) ==
    /\ Audited
    /\ GivesUp(n)
    /\ audit' = audit \cup work[n].rows
    /\ work' = [work EXCEPT ![n].result = IF work[n].result = "refused" THEN "refused_audited"
                                                                        ELSE "stuck_audited"]
    /\ UNCHANGED <<assigned, open, feed, cursor, pinned, lease, accepted, dead, faults, regressed,
                   strikes, outlasted>>

\* Worker.settle, then AdvanceLogDrain or DeferLogDrain.
Record(n) ==
    /\ work[n].result # None
    /\ ~(Audited /\ GivesUp(n))
    /\ IF ~Holds(n)
       THEN UNCHANGED <<cursor, pinned, lease, dead, regressed, strikes, outlasted>>
       ELSE
         /\ lease' = None
         /\ CASE work[n].result = "ok" ->
                   /\ MoveTo(work[n].upto)
                   /\ pinned' = 0
                   /\ strikes' = 0
                   /\ UNCHANGED <<dead, outlasted>>
              [] work[n].result = "failed" /\ ~Stuck(n) ->
                   \* The same batch is sent again after a backoff.
                   /\ strikes' = IF GiveUpAfter = 0 THEN strikes ELSE strikes + 1
                   /\ UNCHANGED <<cursor, pinned, dead, regressed, outlasted>>
              [] work[n].result \in {"refused", "failed"} /\ ~Lone(n) ->
                   \* Half the batch is tried, to find the run the endpoint refuses.
                   /\ pinned' = CHOOSE h \in work[n].rows :
                          Cardinality({s \in work[n].rows : s <= h})
                            = Cardinality(work[n].rows) \div 2
                   /\ strikes' = IF Stuck(n) THEN Min(strikes + 1, GiveUpAfter) ELSE strikes
                   /\ UNCHANGED <<cursor, dead, regressed, outlasted>>
              [] OTHER ->
                   \* A lone run is given up on, after its audit entry when Audited.
                   /\ dead' = dead \cup work[n].rows
                   /\ outlasted' = IF work[n].result \in {"failed", "stuck_audited"}
                                    THEN outlasted \cup work[n].rows ELSE outlasted
                   /\ MoveTo(work[n].upto)
                   /\ pinned' = 0
                   /\ strikes' = 0
    /\ work' = [work EXCEPT ![n] = Idle]
    /\ UNCHANGED <<assigned, open, feed, accepted, faults, audit>>

Crash(n) ==
    /\ work[n] # Idle
    /\ faults < Faults
    /\ faults' = faults + 1
    /\ work' = [work EXCEPT ![n] = Idle]
    /\ UNCHANGED <<assigned, open, feed, cursor, pinned, lease, accepted, dead, regressed, strikes, audit, outlasted>>

\* The lease runs out while its holder may still be working.
Expire ==
    /\ lease # None
    /\ IF work[lease] = Idle
       THEN UNCHANGED faults
       ELSE /\ faults < Faults
            /\ faults' = faults + 1
    /\ lease' = None
    /\ UNCHANGED <<assigned, open, feed, cursor, pinned, work, accepted, dead, regressed, strikes, audit, outlasted>>

Next ==
    \/ Insert
    \/ \E s \in Seqs : Commit(s)
    \/ \E n \in Nodes : Claim(n) \/ Send(n) \/ Audit(n) \/ Record(n) \/ Crash(n)
    \/ Expire

Fairness ==
    /\ WF_vars(Insert)
    /\ \A s \in Seqs : WF_vars(Commit(s))
    /\ \A n \in Nodes : SF_vars(Claim(n)) /\ WF_vars(Send(n)) /\ WF_vars(Audit(n)) /\ WF_vars(Record(n))
    /\ WF_vars(Expire)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ assigned \in 0..Runs
    /\ open \subseteq Seqs
    /\ feed \subseteq Seqs
    /\ cursor \in 0..Runs
    /\ pinned \in 0..Runs
    /\ lease \in Nodes \cup {None}
    /\ dead \subseteq Seqs
    /\ strikes \in 0..GiveUpAfter
    /\ audit \subseteq Seqs /\ outlasted \subseteq Seqs

Delivered == UNION accepted

\* Every row the cursor has passed was accepted or given up on. This covers a row
\* that commits after the cursor passed its seq, and a crash between the move and
\* the send.
Sound(s) ==
    \/ s \in Delivered \cup dead
    \/ \E n \in Nodes : work[n] # Idle /\ s \in work[n].rows

NoRowSkipped ==
    SendBeforeMove =>
        \A s \in Seqs : (s <= cursor /\ s \in feed \cup open) => s \in Delivered \cup dead

\* The same promise without assuming the order of the move and the send.
NoRowLost == \A s \in feed : s <= cursor => Sound(s)

CursorNeverGoesBack == ~regressed

\* A receiver drops a repeat by its batch's dedupe token, so two accepted batches
\* are the same batch or share no run.
RepeatsAreDroppable ==
    \A a, b \in accepted : a = b \/ a \cap b = {}

\* The cursor passes only the runs the endpoint refused, which is false once failed sends can
\* outlast the retries: a long outage that answers 500 gives up the runs it was asked for.
OnlyRefusedRunsDie == dead \subseteq Poison

OnlyRefusedOrOutlastedRunsDie == dead \subseteq Poison \cup outlasted

\* A run the cursor passed without the endpoint accepting it is named in the audit record.
GivenUpAreRecorded == dead \subseteq audit

EveryRunReachesTheDrain ==
    <>(\A s \in Seqs : s \in Delivered \cup dead)
=============================================================================
