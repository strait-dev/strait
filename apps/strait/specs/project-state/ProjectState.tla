---------------------------- MODULE ProjectState ----------------------------
\* The cached project state gate on several API nodes, against a suspension that
\* commits while reads are in flight and invalidations that may never arrive.
\* One project is enough: entries of different projects share nothing but the
\* invalidation counter, which only makes a node read again.
EXTENDS Naturals

CONSTANTS
  Nodes,
  MaxAge,          \* clock ticks an answer may be used after its read began
  MaxClock,
  AgeFromRead,     \* TRUE: an entry expires MaxAge after its read began
  CheckGeneration  \* TRUE: a read is not cached if an invalidation arrived meanwhile

VARIABLES
  clock,
  suspended,       \* the committed state of the project
  suspendedAt,     \* the tick the suspension committed
  entry,           \* each node's cached answer
  read,            \* each node's read in flight
  gen,             \* invalidations each node has applied
  told             \* nodes the invalidation of the suspension reached

vars == <<clock, suspended, suspendedAt, entry, read, gen, told>>

NoEntry == [present |-> FALSE, suspended |-> FALSE, until |-> 0]
NoRead == [busy |-> FALSE, suspended |-> FALSE, began |-> 0, gen |-> 0]

Ticks == 0..MaxClock

Init ==
  /\ clock = 0
  /\ suspended = FALSE
  /\ suspendedAt = 0
  /\ entry = [n \in Nodes |-> NoEntry]
  /\ read = [n \in Nodes |-> NoRead]
  /\ gen = [n \in Nodes |-> 0]
  /\ told = {}

\* The gate answers from the entry while it is fresh.
Usable(n) == entry[n].present /\ clock < entry[n].until

Tick ==
  /\ clock < MaxClock
  /\ clock' = clock + 1
  /\ UNCHANGED <<suspended, suspendedAt, entry, read, gen, told>>

\* The suspension commits. No node knows yet.
Suspend ==
  /\ ~suspended
  /\ suspended' = TRUE
  /\ suspendedAt' = clock
  /\ UNCHANGED <<clock, entry, read, gen, told>>

\* A node with no fresh entry reads the committed state.
BeginRead(n) ==
  /\ ~Usable(n)
  /\ ~read[n].busy
  /\ read' = [read EXCEPT ![n] = [busy |-> TRUE, suspended |-> suspended, began |-> clock, gen |-> gen[n]]]
  /\ UNCHANGED <<clock, suspended, suspendedAt, entry, gen, told>>

\* The read returns, possibly long after, and is cached.
EndRead(n) ==
  /\ read[n].busy
  /\ read' = [read EXCEPT ![n] = NoRead]
  /\ IF CheckGeneration /\ read[n].gen # gen[n]
     THEN UNCHANGED entry
     ELSE entry' = [entry EXCEPT ![n] =
            [present |-> TRUE,
             suspended |-> read[n].suspended,
             until |-> (IF AgeFromRead THEN read[n].began ELSE clock) + MaxAge]]
  /\ UNCHANGED <<clock, suspended, suspendedAt, gen, told>>

\* The local commit hook, the cache bus, or the outbox relay. It may never run
\* for a node.
Invalidate(n) ==
  /\ suspended
  /\ n \notin told
  /\ told' = told \cup {n}
  /\ gen' = [gen EXCEPT ![n] = @ + 1]
  /\ entry' = [entry EXCEPT ![n] = NoEntry]
  /\ UNCHANGED <<clock, suspended, suspendedAt, read>>

Next ==
  \/ Tick
  \/ Suspend
  \/ \E n \in Nodes : BeginRead(n) \/ EndRead(n) \/ Invalidate(n)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ clock \in Ticks
  /\ suspended \in BOOLEAN
  /\ suspendedAt \in Ticks
  /\ told \subseteq Nodes
  /\ \A n \in Nodes : gen[n] \in 0..1

\* A node answers "writable" from its cache for a suspended project only within
\* MaxAge of the suspension, whether or not it was told.
RefusedWithinBound ==
  \A n \in Nodes :
    (suspended /\ Usable(n) /\ ~entry[n].suspended) => clock < suspendedAt + MaxAge

\* A node that was told never answers "writable" from its cache again.
InvalidationSticks ==
  \A n \in told : ~(Usable(n) /\ ~entry[n].suspended)
=============================================================================
