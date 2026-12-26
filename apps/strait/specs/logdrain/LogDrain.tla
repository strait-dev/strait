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
    Audited,        \* a give-up is written to the project's audit record before the cursor passes
    Controls,       \* drains can be paused, stop after failing for long, and the feed has an age
    MaxTime,        \* ticks of the clock, with Controls
    Retain,         \* ticks a feed row is kept
    StopAfter,      \* ticks a drain may keep failing before it stops
    Mutation        \* what is broken with Controls, or "none"

None == "none"
Seqs == 1..Runs

VARIABLES
    assigned,   \* the highest seq handed out
    open,       \* seqs inserted by a relay pass that has not committed
    feed,       \* committed feed rows
    cursor,     \* log_drain_cursors.last_seq
    pinned,     \* log_drain_cursors.batch_upto, 0 when unset
    lease,      \* the node holding the cursor, or None
    work,       \* per node: [from, upto, rows, result, overdue]
    accepted,   \* the batches the endpoint accepted, as sets of seqs
    dead,       \* seqs the cursor passed without the endpoint accepting them
    strikes,    \* log_drain_cursors.failures, capped at GiveUpAfter
    audit,      \* seqs a log_drain.runs_dropped entry names
    outlasted,  \* seqs given up on because failed sends outlasted the retries
    faults,     \* faults used so far
    regressed,  \* the cursor has moved backwards
    pause,      \* the global pause: "off", "on", or "lifted" after its one use
    enabled,    \* log_drains.enabled
    told,       \* the stop of the drain is in the project's audit record
    restarted,  \* an admin turned the drain on again, once
    clock,
    fedAt,      \* when each row was fed
    failing,    \* the last send failed
    failedFor,  \* ticks the drain has been failing while it was allowed to send
    counted,    \* the same as the rule of the stop counts them
    works,      \* the last answer of the endpoint was good, or a refusal of one run's content
    steady,     \* ticks the drain has worked without a break, capped at Retain
    chance,     \* per row: ticks it could have been sent, capped at Retain
    expired,    \* seqs dropped for their age while the drain worked
    wrong       \* what must not happen and did

vars == <<assigned, open, feed, cursor, pinned, lease, work, accepted, dead, faults,
          regressed, strikes, audit, outlasted, pause, enabled, told, restarted, clock, fedAt,
          failing, failedFor, counted, works, steady, chance, expired, wrong>>
\* What the actions without Controls leave alone.
cvars == <<pause, enabled, told, restarted, clock, fedAt, failing, failedFor, counted, works,
           steady, chance, expired, wrong>>
\* What only the age of a working drain's rows needs.
avars == <<works, steady, chance, expired>>
dvars == <<assigned, open, feed, cursor, pinned, lease, work, accepted, dead, faults,
           regressed, strikes, audit, outlasted>>

Idle == [from |-> 0, upto |-> 0, rows |-> {}, result |-> None, overdue |-> FALSE]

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
    /\ pause = "off" /\ enabled = TRUE /\ told = FALSE /\ restarted = FALSE
    /\ clock = 0 /\ fedAt = [s \in Seqs |-> 0] /\ failing = FALSE
    /\ failedFor = 0 /\ counted = 0 /\ wrong = {}
    /\ works = FALSE /\ steady = 0 /\ chance = [s \in Seqs |-> 0] /\ expired = {}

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

Old(s) == clock >= fedAt[s] + Retain

\* The drain has worked for as long as rows are kept, and the whole batch is older than that.
\* The claim decides it, so time after the claim, such as a pause, does not count.
Overdue(rows) ==
    /\ Controls /\ works /\ steady >= Retain
    /\ \A s \in rows : Old(s)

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
               rows |-> {s \in feed : s > cursor /\ s <= upto}, result |-> None,
               overdue |-> Overdue({s \in feed : s > cursor /\ s <= upto})]]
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

---------------------------------------------------------------------------
(* A global pause, a drain that stops after failing for long, and the age of *)
(* the feed. A drain that stopped has sent its project an audit entry before *)
(* its unsent rows go by age. A drain that works but is behind by more than  *)
(* the age stays on, and drops its old rows with an audit entry.             *)

Feeding ==
    /\ Insert
    /\ fedAt' = IF Controls THEN [fedAt EXCEPT ![assigned + 1] = clock] ELSE fedAt
    /\ UNCHANGED <<pause, enabled, told, restarted, clock, failing, failedFor, counted, avars, wrong>>

\* The claim reads the pause and `enabled` in its own statement.
Claiming(n) ==
    /\ enabled
    /\ pause = "on" => Mutation = "claim ignores the pause"
    /\ Claim(n)
    /\ wrong' = IF pause = "on" THEN wrong \cup {"claimed while paused"} ELSE wrong
    /\ UNCHANGED <<pause, enabled, told, restarted, clock, fedAt, failing, failedFor, counted, avars>>

\* The send failed, and the drain has been failing for long enough. The stop comes before
\* giving up on the batch, so the batch waits for the drain to be turned on.
MustStop(n) == Controls /\ work[n].result = "failed" /\ Holds(n) /\ counted >= StopAfter

Auditing(n) == ~MustStop(n) /\ Audit(n) /\ UNCHANGED cvars

\* Only an accepted batch ends the time of failing. A run whose content is refused says
\* nothing about the endpoint, and giving up on a failed one does not make it work.
Recording(n) ==
    /\ ~MustStop(n)
    /\ Record(n)
    /\ IF Controls /\ Holds(n)
       THEN LET ok == work[n].result = "ok"
                failed == work[n].result \in {"failed", "stuck_audited"}
            IN /\ failing' = IF ok THEN FALSE ELSE failing \/ failed
               /\ failedFor' = IF ok THEN 0 ELSE failedFor
               /\ counted' = IF ok THEN 0 ELSE counted
               /\ works' = IF ok THEN TRUE ELSE works /\ ~failed
               /\ steady' = IF failed THEN 0 ELSE steady
       ELSE UNCHANGED <<failing, failedFor, counted, works, steady>>
    /\ UNCHANGED <<pause, enabled, told, restarted, clock, fedAt, chance, expired, wrong>>

\* store.StopLogDrain, one transaction that checks the lease: the audit entry and the stop.
StopDrain(n) ==
    /\ work[n] # Idle /\ MustStop(n)
    /\ enabled' = FALSE
    /\ told' = (Mutation # "stop before the record")
    /\ lease' = None
    /\ work' = [work EXCEPT ![n] = Idle]
    /\ UNCHANGED <<assigned, open, feed, cursor, pinned, accepted, dead, faults, regressed, strikes,
                   audit, outlasted, pause, restarted, clock, fedAt, failing, failedFor, counted, avars, wrong>>

\* Mutation: the entry in a transaction after the stop. A crash is this step not
\* happening.
TellLater ==
    /\ ~enabled /\ ~told /\ told' = TRUE
    /\ UNCHANGED <<dvars, pause, enabled, restarted, clock, fedAt, failing, failedFor, counted, avars, wrong>>

\* An admin turns the drain on again. It goes on from its cursor.
TurnOn ==
    /\ ~enabled /\ ~restarted
    /\ enabled' = TRUE /\ restarted' = TRUE /\ told' = FALSE
    /\ failing' = FALSE /\ failedFor' = 0 /\ counted' = 0
    /\ works' = FALSE /\ steady' = 0
    /\ UNCHANGED <<dvars, pause, clock, fedAt, chance, expired, wrong>>

Pause ==
    /\ Controls /\ pause = "off" /\ pause' = "on"
    /\ UNCHANGED <<dvars, enabled, told, restarted, clock, fedAt, failing, failedFor, counted, avars, wrong>>

\* The first claim after the pause finds a batch that waited for Strait, and starts the time
\* the drain has worked again. Rows fed before or during the pause get their whole age.
Lift ==
    /\ pause = "on" /\ pause' = "lifted"
    /\ steady' = IF Mutation = "the drop ignores the pause" THEN steady ELSE 0
    /\ UNCHANGED <<dvars, enabled, told, restarted, clock, fedAt, failing, failedFor, counted, works,
                   chance, expired, wrong>>

UpTo(n, cap) == IF n < cap THEN n + 1 ELSE cap

\* Time spent paused is not time spent failing, nor time a row could have been sent.
\* A row ages from its insert: a relay pass commits within seconds.
Tick ==
    /\ Controls /\ clock < MaxTime /\ clock' = clock + 1
    /\ LET fails == failing /\ enabled
       IN /\ failedFor' = IF fails /\ pause # "on" THEN failedFor + 1 ELSE failedFor
          /\ counted' = IF fails /\ (pause # "on" \/ Mutation = "the pause counts as failing")
                        THEN counted + 1 ELSE counted
    /\ steady' = IF works /\ enabled /\ (pause # "on" \/ Mutation = "the drop ignores the pause")
                 THEN UpTo(steady, Retain) ELSE steady
    /\ chance' = [s \in Seqs |-> IF s \in feed \cup open /\ s > cursor /\ enabled /\ pause # "on" /\ ~failing
                                 THEN UpTo(chance[s], Retain) ELSE chance[s]]
    /\ UNCHANGED <<dvars, pause, enabled, told, restarted, fedAt, failing, works, expired, wrong>>

\* store.DropOverdueLogDrainRuns, one transaction that checks the lease: the audit entry and
\* the move of the cursor past a batch that was overdue when it was claimed. The endpoint may
\* have accepted the batch before, so it goes as a whole.
Drop(n) ==
    /\ work[n].overdue /\ work[n].result = None /\ Holds(n)
    /\ audit' = IF Mutation = "the drop is not told" THEN audit ELSE audit \cup work[n].rows
    /\ dead' = dead \cup work[n].rows
    /\ expired' = expired \cup work[n].rows
    /\ MoveTo(work[n].upto)
    /\ pinned' = 0 /\ lease' = None
    /\ work' = [work EXCEPT ![n] = Idle]
    /\ wrong' = IF \E s \in work[n].rows : chance[s] < Retain
                THEN wrong \cup {"dropped without its chance"} ELSE wrong
    /\ UNCHANGED <<assigned, open, feed, accepted, faults, strikes, outlasted, pause, enabled, told,
                   restarted, clock, fedAt, failing, failedFor, counted, works, steady, chance>>

\* store.SweepLogDrainFeed: the cursor of a drain that is off passes the rows older than the
\* retention, which then leave the feed. A batch whose end is fixed may have reached the
\* endpoint already, so it goes as a whole: what is left of it would be sent with another token.
Sweep(upto) ==
    /\ Controls /\ lease = None /\ upto \in feed /\ upto > cursor
    /\ ~enabled \/ Mutation = "the sweep looks at age alone"
    /\ upto >= pinned \/ Mutation = "the sweep cuts a batch"
    /\ LET together == {x \in feed : x > cursor /\ x <= upto}
       IN /\ \A x \in together : Old(x)
          /\ feed' = feed \ together
    /\ MoveTo(upto)
    /\ pinned' = IF pinned <= upto THEN 0 ELSE pinned
    /\ wrong' = IF enabled THEN wrong \cup {"removed unsent"} ELSE wrong
    /\ UNCHANGED <<assigned, open, lease, work, accepted, dead, faults, strikes, audit, outlasted>>
    /\ UNCHANGED <<pause, enabled, told, restarted, clock, fedAt, failing, failedFor, counted, avars>>

---------------------------------------------------------------------------

Plain(A) == A /\ UNCHANGED cvars

Next ==
    \/ Feeding
    \/ \E s \in Seqs : Plain(Commit(s)) \/ Sweep(s)
    \/ \E n \in Nodes :
          Claiming(n) \/ Plain(Send(n)) \/ Auditing(n) \/ Recording(n) \/ StopDrain(n)
            \/ Drop(n) \/ Plain(Crash(n))
    \/ Plain(Expire)
    \/ TellLater \/ TurnOn \/ Pause \/ Lift \/ Tick

Fairness ==
    /\ WF_vars(Feeding)
    /\ \A s \in Seqs : WF_vars(Plain(Commit(s)))
    /\ \A n \in Nodes : SF_vars(Claiming(n)) /\ WF_vars(Plain(Send(n))) /\ WF_vars(Auditing(n))
                        /\ WF_vars(Recording(n)) /\ WF_vars(StopDrain(n))
    /\ WF_vars(Plain(Expire))
    /\ WF_vars(Lift)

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
    /\ pause \in {"off", "on", "lifted"} /\ enabled \in BOOLEAN /\ told \in BOOLEAN
    /\ clock \in 0..MaxTime /\ failedFor \in 0..MaxTime /\ counted \in 0..MaxTime
    /\ works \in BOOLEAN /\ steady \in 0..Retain /\ expired \subseteq Seqs
    /\ \A s \in Seqs : chance[s] \in 0..Retain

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

\* With Controls, the runs a working drain is too far behind to send die too.
OnlyRefusedOrOutlastedRunsDie == dead \subseteq Poison \cup outlasted \cup expired

\* A run the cursor passed without the endpoint accepting it is named in the audit record.
GivenUpAreRecorded == dead \subseteq audit

EveryRunReachesTheDrain ==
    <>(\A s \in Seqs : s \in Delivered \cup dead)

\* With Controls.

\* Nothing is claimed while the pause is on. A batch claimed just before can still leave.
NothingClaimedWhilePaused == "claimed while paused" \notin wrong

\* A row the drain has not passed is removed only once the drain has stopped, so a pause
\* of any length loses none.
UnsentRowsAreKept == "removed unsent" \notin wrong

\* A run is dropped for its age only when it could have been sent for that long: neither a
\* pause nor a failing endpoint used up its time.
DroppedOnlyAfterItsChance == "dropped without its chance" \notin wrong

\* A drain that is stopped has told its project.
StopIsTold == ~enabled => told

\* The pause does not bring the stop nearer.
StopsOnlyAfterFailing == ~enabled => failedFor >= StopAfter

\* Every run is accepted or given up on, unless the drain stopped at some time.
EveryRunReachesTheDrainOrItStops ==
    <>[](~enabled \/ restarted \/ \A s \in Seqs : s \in Delivered \cup dead)
=============================================================================
