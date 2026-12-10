----------------------------- MODULE BulkReplay -----------------------------
(* Concurrent bulk replays of workflow runs. Each request is one transaction  *)
(* that replays its items one by one, each under a savepoint. A replay of a   *)
(* workflow with a run limit takes that workflow's lock and keeps it until    *)
(* the transaction commits. A request that waits for a lock in a cycle is     *)
(* picked by deadlock detection and fails that item.                          *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Requests,  \* bulk replays
          Triggers,  \* single starts, each of one workflow
          Workflows, \* numbers: their order is the order of the workflow ids
          Items,     \* items of one bulk replay
          SortedItems \* FALSE: a replay takes its items in the order of the request

Writers == Requests \cup Triggers

Lists(n) == [1..n -> Workflows]
IsSorted(f) == \A i, j \in DOMAIN f : i < j => f[i] <= f[j]
Sorted(f) == CHOOSE g \in Lists(Len(f)) :
               /\ IsSorted(g)
               /\ \A w \in Workflows :
                    Cardinality({ i \in DOMAIN g : g[i] = w }) = Cardinality({ i \in DOMAIN f : f[i] = w })

VARIABLES order,    \* the workflow of each item, in the order taken
          next,     \* the item each writer is at
          held,     \* the locks each writer holds
          waiting,  \* the writers blocked on a lock
          finished, \* writers that committed
          errors    \* items that failed as a deadlock victim

vars == <<order, next, held, waiting, finished, errors>>

(* replayOrder sorts the items by workflow id before the first one runs. *)
Init ==
  /\ \E sent \in [Requests -> Lists(Items)], single \in [Triggers -> Lists(1)] :
       order = [w \in Writers |->
                 IF w \in Triggers THEN single[w]
                 ELSE IF SortedItems THEN Sorted(sent[w]) ELSE sent[w]]
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ waiting = {}
  /\ finished = {}
  /\ errors = 0

Item(w) == order[w][next[w]]
Pending(w) == w \notin finished /\ next[w] <= Len(order[w])
Holder(l) == { w \in Writers : l \in held[w] }

(* takeWorkflowRunPlace: the lock is reentrant, and a place is kept with it. *)
Start(w) ==
  /\ Pending(w) /\ Holder(Item(w)) \subseteq {w}
  /\ held' = [held EXCEPT ![w] = @ \cup {Item(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, finished, errors>>

(* The workflow is at its run limit: the savepoint rolls back, which releases a *)
(* lock the item itself took.                                                   *)
Refuse(w) ==
  /\ Pending(w) /\ Holder(Item(w)) \subseteq {w}
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, held, finished, errors>>

Wait(w) ==
  /\ Pending(w) /\ w \notin waiting /\ Holder(Item(w)) \ {w} # {}
  /\ waiting' = waiting \cup {w}
  /\ UNCHANGED <<order, next, held, finished, errors>>

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ from \in waiting
  /\ \E h \in Holder(Item(from)) :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

Detect(w) ==
  /\ w \in waiting /\ Reaches(w, w, {w})
  /\ errors' = errors + 1
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ waiting' = waiting \ {w}
  /\ UNCHANGED <<order, held, finished>>

Commit(w) ==
  /\ w \notin finished /\ next[w] > Len(order[w])
  /\ held' = [held EXCEPT ![w] = {}]
  /\ finished' = finished \cup {w}
  /\ UNCHANGED <<order, next, waiting, errors>>

Done == finished = Writers /\ UNCHANGED vars

Step(w) == Start(w) \/ Refuse(w) \/ Wait(w) \/ Detect(w) \/ Commit(w)

Next == (\E w \in Writers : Step(w)) \/ Done

Spec == Init /\ [][Next]_vars /\ \A w \in Writers : SF_vars(Step(w))

TypeOK ==
  /\ waiting \subseteq Writers
  /\ finished \subseteq Writers
  /\ errors \in Nat

(* No item is ever failed as a deadlock victim. *)
NoDeadlock == errors = 0

(* The run limit of a workflow is counted by one writer at a time. *)
OneHolder == \A v, w \in Writers : v # w => held[v] \cap held[w] = {}

AllFinish == <>(finished = Writers)
=============================================================================
