---------------------------- MODULE BatchCreate ----------------------------
(* Concurrent job creates in one project. Each writer is a transaction that  *)
(* inserts its slugs one by one, each under a savepoint, and keeps what it   *)
(* inserted until it commits. A writer that waits for a slug another holds   *)
(* in a cycle is picked by deadlock detection: the savepoint rolls back, the *)
(* transaction keeps the slugs of its earlier items.                         *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Batches,   \* batch creates, which take the project lock
          Singles,   \* single creates, which take no lock
          Slugs,
          ProjectLock \* FALSE: batches take no lock

Writers == Batches \cup Singles

(* A batch sends every slug once, in any order. A single sends one. *)
Orders(S) == { f \in [1..Cardinality(S) -> S] : \A i, j \in 1..Cardinality(S) : i # j => f[i] # f[j] }

VARIABLES order,     \* the slugs each writer sends
          next,      \* the item each writer is at
          held,      \* slugs inserted and not committed
          waiting,   \* the writers blocked on a slug
          lock,      \* the writer holding the project lock, or "none"
          started,   \* writers past their first step
          committed, \* slugs stored
          finished,  \* writers that committed
          errors     \* items that failed as a deadlock victim

vars == <<order, next, held, waiting, lock, started, committed, finished, errors>>

Init ==
  /\ order \in [Writers -> Orders(Slugs) \cup { <<s>> : s \in Slugs }]
  /\ \A b \in Batches : order[b] \in Orders(Slugs)
  /\ \A s \in Singles : Len(order[s]) = 1
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ waiting = {}
  /\ lock = "none"
  /\ started = {}
  /\ committed = {}
  /\ finished = {}
  /\ errors = 0

Item(w) == order[w][next[w]]
Pending(w) == w \in started /\ w \notin finished /\ next[w] <= Len(order[w])
Holder(s) == { w \in Writers : s \in held[w] }

(* handleBatchCreateJobs takes store.LockJobBatchCreate before its first item. *)
Start(w) ==
  /\ w \notin started
  /\ IF ProjectLock /\ w \in Batches
       THEN lock = "none" /\ lock' = w
       ELSE UNCHANGED lock
  /\ started' = started \cup {w}
  /\ UNCHANGED <<order, next, held, waiting, committed, finished, errors>>

(* createJob: the insert of a slug that is stored fails the item. *)
Conflict(w) ==
  /\ Pending(w) /\ Item(w) \in committed
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, held, lock, started, committed, finished, errors>>

(* createJob: the insert of a free slug holds it until commit. *)
Insert(w) ==
  /\ Pending(w) /\ Item(w) \notin committed /\ Holder(Item(w)) = {}
  /\ held' = [held EXCEPT ![w] = @ \cup {Item(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, lock, started, committed, finished, errors>>

(* The unique index makes the insert wait for the transaction that holds it. *)
Wait(w) ==
  /\ Pending(w) /\ w \notin waiting
  /\ Item(w) \notin committed /\ Holder(Item(w)) \ {w} # {}
  /\ waiting' = waiting \cup {w}
  /\ UNCHANGED <<order, next, held, lock, started, committed, finished, errors>>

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
  /\ UNCHANGED <<order, held, lock, started, committed, finished>>

(* rlsTxMiddleware commits: the slugs are stored and the lock is released. *)
Commit(w) ==
  /\ w \in started /\ w \notin finished /\ next[w] > Len(order[w])
  /\ committed' = committed \cup held[w]
  /\ held' = [held EXCEPT ![w] = {}]
  /\ finished' = finished \cup {w}
  /\ lock' = IF lock = w THEN "none" ELSE lock
  /\ UNCHANGED <<order, next, waiting, started, errors>>

Done == finished = Writers /\ UNCHANGED vars

Step(w) == Start(w) \/ Conflict(w) \/ Insert(w) \/ Wait(w) \/ Detect(w) \/ Commit(w)

Next == (\E w \in Writers : Step(w)) \/ Done

Spec == Init /\ [][Next]_vars /\ \A w \in Writers : SF_vars(Step(w))

TypeOK ==
  /\ waiting \subseteq Writers
  /\ finished \subseteq started
  /\ committed \subseteq Slugs
  /\ errors \in Nat
  /\ lock \in Writers \cup {"none"}

(* No item is ever failed as a deadlock victim. *)
NoDeadlock == errors = 0

(* A slug is held or stored by one writer at a time. *)
StoredOnce ==
  /\ \A v, w \in Writers : v # w => held[v] \cap held[w] = {}
  /\ \A w \in Writers : held[w] \cap committed = {}

EverySlugStored == finished = Writers => committed = UNION { { order[w][i] : i \in 1..Len(order[w]) } : w \in Writers }

AllFinish == <>(finished = Writers)
=============================================================================
