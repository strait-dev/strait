----------------------------- MODULE BulkReplay -----------------------------
(* Concurrent bulk replays of workflow runs. Each request is one transaction  *)
(* that replays its items one by one, each under a savepoint. A replay of a   *)
(* workflow with a run limit takes that workflow's lock, then the lock of the *)
(* sub-workflow it starts, and keeps both until the transaction commits. A    *)
(* single start takes the same two in the same order. A writer that waits for *)
(* a lock in a cycle is failed by deadlock detection.                         *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Requests,  \* bulk replays
          Triggers,  \* single starts, each of one workflow
          Workflows, \* numbers: their order is the order of the workflow ids
          Parent,    \* the workflow with a sub-workflow step
          Sub,       \* the workflow that step starts
          Items,     \* items of one bulk replay
          UpFront    \* "parents_first", "by_id", or "none"

ASSUME Parent \in Workflows /\ Sub \in Workflows /\ Parent # Sub

Writers == Requests \cup Triggers

Takes(w) == IF w = Parent THEN <<Parent, Sub>> ELSE <<w>>
Height(w) == IF w = Parent THEN 1 ELSE 0

Lists(n) == [1..n -> Workflows]
Range(f) == { f[i] : i \in DOMAIN f }

RECURSIVE Flatten(_)
Flatten(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Flatten(Tail(ss))

RECURSIVE Sorted(_, _)
Sorted(S, Before(_, _)) ==
  IF S = {} THEN <<>>
  ELSE LET first == CHOOSE x \in S : \A y \in S \ {x} : Before(x, y)
       IN <<first>> \o Sorted(S \ {first}, Before)

ById(a, b) == a < b
ParentsFirst(a, b) == Height(a) > Height(b) \/ (Height(a) = Height(b) /\ a < b)

(* replayOrder sorts the items by workflow id. *)
RECURSIVE ItemOrder(_)
ItemOrder(sent) ==
  IF sent = <<>> THEN <<>>
  ELSE LET least == CHOOSE i \in DOMAIN sent : \A j \in DOMAIN sent : sent[i] <= sent[j]
           rest == [k \in 1..(Len(sent) - 1) |-> IF k < least THEN sent[k] ELSE sent[k + 1]]
       IN <<sent[least]>> \o ItemOrder(rest)

(* The workflows a replay may start a run of: its items and their sub-workflows. *)
Closure(sent) == UNION { Range(Takes(sent[i])) : i \in DOMAIN sent }

Program(sent) ==
  LET order == ItemOrder(sent)
      items == Flatten([i \in DOMAIN order |-> Takes(order[i])])
  IN CASE UpFront = "parents_first" -> Sorted(Closure(sent), ParentsFirst) \o items
       [] UpFront = "by_id" -> Sorted(Closure(sent), ById) \o items
       [] OTHER -> items

VARIABLES program,  \* the locks each writer takes, in order
          next,     \* the lock each writer is at
          held,     \* the locks each writer holds
          finished  \* writers that committed

vars == <<program, next, held, finished>>

(* lockReplayRunLimits takes the locks of the closure before the first item. *)
Init ==
  /\ \E sent \in [Requests -> Lists(Items)], single \in [Triggers -> Lists(1)] :
       program = [w \in Writers |-> IF w \in Triggers THEN Takes(single[w][1]) ELSE Program(sent[w])]
  /\ next = [w \in Writers |-> 1]
  /\ held = [w \in Writers |-> {}]
  /\ finished = {}

Pending(w) == w \notin finished /\ next[w] <= Len(program[w])
Want(w) == program[w][next[w]]
Holder(l) == { w \in Writers : l \in held[w] }

(* pg_advisory_xact_lock: reentrant, kept until the transaction ends. *)
Take(w) ==
  /\ Pending(w) /\ Holder(Want(w)) \subseteq {w}
  /\ held' = [held EXCEPT ![w] = @ \cup {Want(w)}]
  /\ next' = [next EXCEPT ![w] = @ + 1]
  /\ UNCHANGED <<program, finished>>

Commit(w) ==
  /\ w \notin finished /\ next[w] > Len(program[w])
  /\ held' = [held EXCEPT ![w] = {}]
  /\ finished' = finished \cup {w}
  /\ UNCHANGED <<program, next>>

Done == finished = Writers /\ UNCHANGED vars

Next == (\E w \in Writers : Take(w) \/ Commit(w)) \/ Done

Spec == Init /\ [][Next]_vars

Blocked(w) == Pending(w) /\ Holder(Want(w)) \ {w} # {}

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ Blocked(from)
  /\ \E h \in Holder(Want(from)) \ {from} :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

TypeOK == finished \subseteq Writers

(* No writer waits in a cycle. *)
NoDeadlock == \A w \in Writers : ~Reaches(w, w, {w})

(* The run limit of a workflow is counted by one writer at a time. *)
OneHolder == \A v, w \in Writers : v # w => held[v] \cap held[w] = {}
=============================================================================
