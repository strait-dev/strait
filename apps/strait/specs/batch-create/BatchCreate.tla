---------------------------- MODULE BatchCreate ----------------------------
(* Concurrent job creates in one project. Each writer is a transaction that  *)
(* inserts its slugs one by one, each under a savepoint, and keeps what it   *)
(* inserted until it commits. A writer that waits for a slug another holds   *)
(* in a cycle is picked by deadlock detection: the savepoint rolls back, the *)
(* transaction keeps the slugs of its earlier items.                         *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Batches,   \* batch creates
          Singles,   \* single creates
          Slugs,     \* numbers: their order is the order of the slugs
          SortedInserts \* FALSE: a batch inserts in the order of its request

Writers == Batches \cup Singles

(* A batch sends some of the slugs, each once, in any order. A single sends one. *)
Orders(S) == { f \in [1..Cardinality(S) -> S] : \A i, j \in 1..Cardinality(S) : i # j => f[i] # f[j] }
Requests == UNION { Orders(S) : S \in (SUBSET Slugs) \ {{}} }

Sorted(f) == CHOOSE g \in Orders({ f[i] : i \in 1..Len(f) }) : \A i, j \in 1..Len(f) : i < j => g[i] < g[j]

VARIABLES order,     \* the slugs each writer inserts, in order
          next,      \* the item each writer is at
          held,      \* slugs inserted and not committed
          waiting,   \* the writers blocked on a slug
          committed, \* slugs stored
          finished,  \* writers that committed
          errors     \* items that failed as a deadlock victim

vars == <<order, next, held, waiting, committed, finished, errors>>

(* handleBatchCreateJobs prepares every item and then inserts them in the order  *)
(* batchInsertOrder gives.                                                       *)
Init ==
  /\ \E sent \in [Writers -> Requests] :
       /\ \A s \in Singles : Len(sent[s]) = 1
       /\ order = [w \in Writers |-> IF SortedInserts THEN Sorted(sent[w]) ELSE sent[w]]
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ waiting = {}
  /\ committed = {}
  /\ finished = {}
  /\ errors = 0

Item(w) == order[w][next[w]]
Pending(w) == w \notin finished /\ next[w] <= Len(order[w])
Holder(s) == { w \in Writers : s \in held[w] }

(* createJob: the insert of a slug that is stored fails the item. *)
Conflict(w) ==
  /\ Pending(w) /\ Item(w) \in committed
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, held, committed, finished, errors>>

(* createJob: the insert of a free slug holds it until commit. *)
Insert(w) ==
  /\ Pending(w) /\ Item(w) \notin committed /\ Holder(Item(w)) = {}
  /\ held' = [held EXCEPT ![w] = @ \cup {Item(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, committed, finished, errors>>

(* The unique index makes the insert wait for the transaction that holds it. *)
Wait(w) ==
  /\ Pending(w) /\ w \notin waiting
  /\ Item(w) \notin committed /\ Holder(Item(w)) \ {w} # {}
  /\ waiting' = waiting \cup {w}
  /\ UNCHANGED <<order, next, held, committed, finished, errors>>

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ from \in waiting
  /\ \E h \in Holder(Item(from)) :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

(* Deadlock detection: the item's savepoint rolls back, its error is 40P01. *)
Detect(w) ==
  /\ w \in waiting /\ Reaches(w, w, {w})
  /\ errors' = errors + 1
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, held, committed, finished>>

(* rlsTxMiddleware commits: the slugs are stored. *)
Commit(w) ==
  /\ w \notin finished /\ next[w] > Len(order[w])
  /\ committed' = committed \cup held[w]
  /\ held' = [held EXCEPT ![w] = {}]
  /\ finished' = finished \cup {w}
  /\ UNCHANGED <<order, next, waiting, errors>>

Done == finished = Writers /\ UNCHANGED vars

Step(w) == Conflict(w) \/ Insert(w) \/ Wait(w) \/ Detect(w) \/ Commit(w)

Next == (\E w \in Writers : Step(w)) \/ Done

Spec == Init /\ [][Next]_vars /\ \A w \in Writers : SF_vars(Step(w))

TypeOK ==
  /\ waiting \subseteq Writers
  /\ finished \subseteq Writers
  /\ committed \subseteq Slugs
  /\ errors \in Nat

(* No item is ever failed as a deadlock victim. *)
NoDeadlock == errors = 0

(* A slug is held or stored by one writer at a time. *)
StoredOnce ==
  /\ \A v, w \in Writers : v # w => held[v] \cap held[w] = {}
  /\ \A w \in Writers : held[w] \cap committed = {}

EverySlugStored == finished = Writers => committed = UNION { { order[w][i] : i \in 1..Len(order[w]) } : w \in Writers }

AllFinish == <>(finished = Writers)
=============================================================================
