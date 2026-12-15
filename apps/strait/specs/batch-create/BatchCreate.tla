---------------------------- MODULE BatchCreate ----------------------------
(* Concurrent job creates in one project. Each writer is a transaction that  *)
(* inserts its slugs one by one, each under a savepoint, and keeps what it   *)
(* inserted until it commits. A create of a cron job also takes the lock of  *)
(* the cron schedule limit, kept until commit. A writer that waits in a      *)
(* cycle is failed by deadlock detection.                                    *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Batches,        \* batch creates
          Singles,        \* single creates
          Slugs,          \* numbers: their order is the order of the slugs
          SortedInserts,  \* FALSE: a batch inserts in the order of its request
          LocksFirst,     \* FALSE: the cron lock is taken at the first cron job
          WithCron        \* each writer may have a cron job

Writers == Batches \cup Singles
Cron == 0  \* the cron schedule limit lock; slugs are positive

(* A batch sends some of the slugs, each once, in any order. A single sends one. *)
Orders(S) == { f \in [1..Cardinality(S) -> S] : \A i, j \in 1..Cardinality(S) : i # j => f[i] # f[j] }
Requests == UNION { Orders(S) : S \in (SUBSET Slugs) \ {{}} }
Range(f) == { f[i] : i \in 1..Len(f) }

Sorted(f) == CHOOSE g \in Orders(Range(f)) : \A i, j \in 1..Len(f) : i < j => g[i] < g[j]

VARIABLES order,     \* the slugs each writer inserts, in order
          cron,      \* the cron jobs of each writer
          next,      \* the item each writer is at
          held,      \* slugs inserted and not committed
          locked,    \* the writers holding the cron lock
          waiting,   \* the writers blocked
          committed, \* slugs stored
          finished,  \* writers that committed
          errors     \* items that failed as a deadlock victim

vars == <<order, cron, next, held, locked, waiting, committed, finished, errors>>

CronSets == IF WithCron THEN {{}} \cup { {s} : s \in Slugs } ELSE {{}}

(* handleBatchCreateJobs prepares every item and then inserts them in the order  *)
(* batchInsertOrder gives.                                                       *)
Init ==
  /\ \E sent \in [Writers -> Requests] :
       /\ \A s \in Singles : Len(sent[s]) = 1
       /\ order = [w \in Writers |-> IF SortedInserts THEN Sorted(sent[w]) ELSE sent[w]]
       /\ \E c \in [Writers -> CronSets] :
            /\ \A w \in Writers : c[w] \subseteq Range(sent[w])
            /\ cron = c
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ locked = {}
  /\ waiting = {}
  /\ committed = {}
  /\ finished = {}
  /\ errors = 0

Item(w) == order[w][next[w]]
Pending(w) == w \notin finished /\ next[w] <= Len(order[w])
Holder(s) == { w \in Writers : s \in held[w] }

(* The lock a writer needs before it can go on: lockBatchLimits takes the cron   *)
(* lock before the first insert, a single create takes it before its own.        *)
NeedsLock(w) ==
  /\ Pending(w) /\ w \notin locked
  /\ IF LocksFirst THEN cron[w] # {} ELSE Item(w) \in cron[w]

(* What the writer waits for: the writers in its way. *)
Blockers(w) ==
  IF NeedsLock(w) THEN locked \ {w}
  ELSE IF Pending(w) /\ Item(w) \notin committed THEN Holder(Item(w)) \ {w}
  ELSE {}

Lock(w) ==
  /\ NeedsLock(w) /\ locked = {}
  /\ locked' = {w}
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, next, held, committed, finished, errors>>

(* createJob: the insert of a slug that is stored fails the item. *)
Conflict(w) ==
  /\ Pending(w) /\ ~NeedsLock(w) /\ Item(w) \in committed
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, held, locked, committed, finished, errors>>

(* createJob: the insert of a free slug holds it until commit. *)
Insert(w) ==
  /\ Pending(w) /\ ~NeedsLock(w) /\ Item(w) \notin committed /\ Holder(Item(w)) = {}
  /\ held' = [held EXCEPT ![w] = @ \cup {Item(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, locked, committed, finished, errors>>

(* An insert waits for the transaction that holds the slug, a lock for its holder. *)
Wait(w) ==
  /\ w \notin finished /\ w \notin waiting /\ Blockers(w) # {}
  /\ waiting' = waiting \cup {w}
  /\ UNCHANGED <<order, cron, next, held, locked, committed, finished, errors>>

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ from \in waiting
  /\ \E h \in Blockers(from) :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

(* Deadlock detection: the item's savepoint rolls back, its error is 40P01. *)
Detect(w) ==
  /\ w \in waiting /\ Reaches(w, w, {w})
  /\ errors' = errors + 1
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, held, locked, committed, finished>>

(* rlsTxMiddleware commits: the slugs are stored. *)
Commit(w) ==
  /\ w \notin finished /\ next[w] > Len(order[w])
  /\ committed' = committed \cup held[w]
  /\ held' = [held EXCEPT ![w] = {}]
  /\ locked' = locked \ {w}
  /\ finished' = finished \cup {w}
  /\ UNCHANGED <<order, cron, next, waiting, errors>>

Done == finished = Writers /\ UNCHANGED vars

Step(w) == Lock(w) \/ Conflict(w) \/ Insert(w) \/ Wait(w) \/ Detect(w) \/ Commit(w)

Next == (\E w \in Writers : Step(w)) \/ Done

Spec == Init /\ [][Next]_vars /\ \A w \in Writers : SF_vars(Step(w))

TypeOK ==
  /\ waiting \subseteq Writers
  /\ finished \subseteq Writers
  /\ locked \subseteq Writers
  /\ committed \subseteq Slugs
  /\ errors \in Nat

(* No item is ever failed as a deadlock victim. *)
NoDeadlock == errors = 0

(* A slug is held or stored by one writer at a time. *)
StoredOnce ==
  /\ \A v, w \in Writers : v # w => held[v] \cap held[w] = {}
  /\ \A w \in Writers : held[w] \cap committed = {}

AllFinish == <>(finished = Writers)
=============================================================================
