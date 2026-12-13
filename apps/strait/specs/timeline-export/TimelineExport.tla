--------------------------- MODULE TimelineExport ---------------------------
(* One batch of the relay's analytics export: the run rows, then the timeline *)
(* rows of the same runs read in pages ordered by run, each run's event       *)
(* marked once its last row is in. The fence and the leader election are in   *)
(* specs/outbox.                                                             *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    PageSize,          \* timeline rows read and inserted at a time
    MaxFaults,         \* outages and crashes
    Refused,           \* runs whose timeline rows ClickHouse refuses
    MarkAtPageEnd,     \* mutation: mark the run a full page ends inside
    ResumeFromCursor   \* mutation: advance on read, and keep the cursor

Runs == 1..3
Rows == 1..5
Owner(p) == IF p <= 3 THEN 1 ELSE IF p = 4 THEN 2 ELSE 3

VARIABLES phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults

vars == <<phase, cursor, page, stored, summaries, refusedSeen, dead, exported, faults>>

Init ==
    /\ phase = "idle" /\ cursor = 0 /\ page = {}
    /\ stored = {} /\ summaries = {} /\ refusedSeen = {} /\ dead = {}
    /\ exported = {} /\ faults = 0

TypeOK ==
    /\ phase \in {"idle", "summaries", "read", "insert", "mark"}
    /\ cursor \in 0..5 /\ page \subseteq Rows /\ stored \subseteq Rows
    /\ summaries \subseteq Runs /\ refusedSeen \subseteq Runs /\ dead \subseteq Runs
    /\ exported \subseteq Runs /\ faults \in 0..MaxFaults

\* exportPass reads the events still unexported while it holds the fence.
Start ==
    /\ phase = "idle" /\ exported # Runs
    /\ phase' = "summaries"
    /\ cursor' = IF ResumeFromCursor THEN cursor ELSE 0
    /\ refusedSeen' = IF ResumeFromCursor THEN refusedSeen ELSE {}
    /\ UNCHANGED <<page, stored, summaries, dead, exported, faults>>

\* insertAnalytics of the run rows.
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

\* insertAnalytics of one page: a refused run's rows are set aside for
\* event_export_dead, the others are inserted.
InsertPage ==
    /\ phase = "insert"
    /\ stored' = stored \cup {p \in page : Owner(p) \notin Refused}
    /\ refusedSeen' = refusedSeen \cup ({Owner(p) : p \in page} \cap Refused)
    /\ phase' = "mark"
    /\ UNCHANGED <<cursor, page, summaries, dead, exported, faults>>

\* markExported, in one fenced transaction: a short page ends every timeline, a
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

Next == Start \/ InsertSummaries \/ ReadPage \/ InsertPage \/ Mark \/ Fault

Spec == Init /\ [][Next]_vars
        /\ WF_vars(Start) /\ WF_vars(InsertSummaries) /\ WF_vars(ReadPage)
        /\ WF_vars(InsertPage) /\ WF_vars(Mark)

\* A marked run is whole: it has its row, and every timeline row is in ClickHouse
\* unless the run is in event_export_dead.
MarkedIsComplete ==
    \A r \in exported :
        /\ r \in summaries
        /\ \A p \in Rows : Owner(p) = r => p \in stored \/ r \in dead

EveryRunIsExported == <>(exported = Runs)
=============================================================================
