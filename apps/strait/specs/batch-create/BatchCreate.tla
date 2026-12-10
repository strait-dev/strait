---------------------------- MODULE BatchCreate ----------------------------
(* Concurrent job creates in one project. Each writer is a transaction that  *)
(* inserts its slugs one by one, each under a savepoint, and keeps what it   *)
(* inserted until it commits. A create of a cron job also takes the lock of  *)
(* the cron schedule limit, kept until commit. A batch may chain one of its  *)
(* jobs to another, which must then be stored with it. A writer that waits   *)
(* in a cycle is failed by deadlock detection.                               *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Batches,        \* batch creates
          Singles,        \* single creates
          Slugs,          \* numbers: their order is the order of the slugs
          SortedInserts,  \* FALSE: a batch inserts in the order of its request
          LocksFirst,     \* FALSE: the cron lock is taken at the first cron job
          DropSources,    \* FALSE: a source stays when its target failed
          Chainer,        \* the batch whose jobs chain
          WithCron,       \* each writer may have a cron job
          WithChains      \* Chainer may chain its jobs

Writers == Batches \cup Singles
Cron == 0  \* the cron schedule limit lock; slugs are positive

(* A batch sends some of the slugs, each once, in any order. A single sends one. *)
Orders(S) == { f \in [1..Cardinality(S) -> S] : \A i, j \in 1..Cardinality(S) : i # j => f[i] # f[j] }
Requests == UNION { Orders(S) : S \in (SUBSET Slugs) \ {{}} }
Range(f) == { f[i] : i \in 1..Len(f) }

Sorted(f) == CHOOSE g \in Orders(Range(f)) : \A i, j \in 1..Len(f) : i < j => g[i] < g[j]

VARIABLES order,     \* the slugs each writer inserts, in order
          cron,      \* the cron jobs of each writer
          chain,     \* <<source, target>> pairs of each writer
          dropped,   \* sources given up because their target failed
          next,      \* the item each writer is at
          held,      \* slugs inserted and not committed
          locked,    \* the writers holding the cron lock
          waiting,   \* the writers blocked
          committed, \* slugs stored
          wrote,     \* what each finished writer stored
          finished,  \* writers that committed
          errors     \* items that failed as a deadlock victim

vars == <<order, cron, chain, dropped, next, held, locked, waiting, committed, wrote, finished, errors>>

CronSets == IF WithCron THEN {{}} \cup { {s} : s \in Slugs } ELSE {{}}

(* No chain, one chain, a ring of two, or one chain through another. *)
Pairs == { p \in Slugs \X Slugs : p[1] # p[2] }
ChainSets ==
  IF ~WithChains THEN {{}}
  ELSE {{}} \cup { {p} : p \in Pairs } \cup { {p, <<p[2], p[1]>>} : p \in Pairs }
       \cup { {p, q} : p \in Pairs, q \in Pairs }

(* handleBatchCreateJobs prepares every item and then inserts them in the order  *)
(* batchInsertOrder gives.                                                       *)
Init ==
  /\ \E sent \in [Writers -> Requests] :
       /\ \A s \in Singles : Len(sent[s]) = 1
       /\ order = [w \in Writers |-> IF SortedInserts THEN Sorted(sent[w]) ELSE sent[w]]
       /\ \E c \in [Writers -> CronSets] :
            /\ \A w \in Writers : c[w] \subseteq Range(sent[w])
            /\ cron = c
       /\ \E ch \in ChainSets :
            /\ \A p \in ch : p[1] \in Range(sent[Chainer]) /\ p[2] \in Range(sent[Chainer])
            /\ chain = [w \in Writers |-> IF w = Chainer THEN ch ELSE {}]
  /\ dropped = [w \in Writers |-> {}]
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ locked = {}
  /\ waiting = {}
  /\ committed = {}
  /\ wrote = [w \in Writers |-> {}]
  /\ finished = {}
  /\ errors = 0

Item(w) == order[w][next[w]]
Pending(w) == w \notin finished /\ next[w] <= Len(order[w])
Holder(s) == { w \in Writers : s \in held[w] }
Live(w) == Pending(w) /\ Item(w) \notin dropped[w]
Remaining(w) == cron[w] \ dropped[w]

(* The lock a writer needs before it can go on: lockBatchLimits takes the cron   *)
(* lock before the first insert, a single create takes it before its own.        *)
NeedsLock(w) ==
  /\ Pending(w) /\ w \notin locked
  /\ IF LocksFirst THEN Remaining(w) # {} ELSE Live(w) /\ Item(w) \in cron[w]

(* What the writer waits for: the writers in its way. *)
Blockers(w) ==
  IF NeedsLock(w) THEN locked \ {w}
  ELSE IF Live(w) /\ Item(w) \notin committed THEN Holder(Item(w)) \ {w}
  ELSE {}

Lock(w) ==
  /\ NeedsLock(w) /\ locked = {}
  /\ locked' = {w}
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, chain, dropped, next, held, committed, wrote, finished, errors>>

(* A source given up is not inserted again. *)
Skip(w) ==
  /\ Pending(w) /\ ~NeedsLock(w) /\ Item(w) \in dropped[w]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ UNCHANGED <<order, cron, chain, dropped, held, locked, waiting, committed, wrote, finished, errors>>

(* createJob: the insert of a slug that is stored fails the item. *)
Conflict(w) ==
  /\ Live(w) /\ ~NeedsLock(w) /\ Item(w) \in committed
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, chain, dropped, held, locked, committed, wrote, finished, errors>>

(* createJob: the insert of a free slug holds it until commit. *)
Insert(w) ==
  /\ Live(w) /\ ~NeedsLock(w) /\ Item(w) \notin committed /\ Holder(Item(w)) = {}
  /\ held' = [held EXCEPT ![w] = @ \cup {Item(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, cron, chain, dropped, locked, committed, wrote, finished, errors>>

(* An insert waits for the transaction that holds the slug, a lock for its holder. *)
Wait(w) ==
  /\ w \notin finished /\ w \notin waiting /\ Blockers(w) # {}
  /\ waiting' = waiting \cup {w}
  /\ UNCHANGED <<order, cron, chain, dropped, next, held, locked, committed, wrote, finished, errors>>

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
  /\ UNCHANGED <<order, cron, chain, dropped, held, locked, committed, wrote, finished>>

(* The sources whose target the pass did not insert. *)
Unmet(w) == { p[1] : p \in { q \in chain[w] : q[1] \in held[w] /\ q[2] \notin held[w] } }

(* storeBatch: the pass shares a savepoint, which rolls back to run again       *)
(* without the sources left alone. The locks taken before it stay.              *)
Redo(w) ==
  /\ DropSources
  /\ w \notin finished /\ next[w] > Len(order[w]) /\ Unmet(w) # {}
  /\ dropped' = [dropped EXCEPT ![w] = @ \cup Unmet(w)]
  /\ held' = [held EXCEPT ![w] = {}]
  /\ next' = [next EXCEPT ![w] = 1]
  /\ UNCHANGED <<order, cron, chain, locked, waiting, committed, wrote, finished, errors>>

(* rlsTxMiddleware commits: the slugs are stored. *)
Commit(w) ==
  /\ w \notin finished /\ next[w] > Len(order[w])
  /\ ~DropSources \/ Unmet(w) = {}
  /\ committed' = committed \cup held[w]
  /\ wrote' = [wrote EXCEPT ![w] = held[w]]
  /\ held' = [held EXCEPT ![w] = {}]
  /\ locked' = locked \ {w}
  /\ finished' = finished \cup {w}
  /\ UNCHANGED <<order, cron, chain, dropped, next, waiting, errors>>

Done == finished = Writers /\ UNCHANGED vars

Step(w) == Lock(w) \/ Skip(w) \/ Conflict(w) \/ Insert(w) \/ Wait(w) \/ Detect(w) \/ Redo(w) \/ Commit(w)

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

(* A stored source was stored with its target. *)
ChainedTogether ==
  \A w \in finished : \A p \in chain[w] : p[1] \in wrote[w] => p[2] \in wrote[w]

AllFinish == <>(finished = Writers)
=============================================================================
