--------------------------- MODULE BulkItemLocks ----------------------------
(* Concurrent bulk requests whose items take locks and keep them until the   *)
(* request commits. Two shapes:                                              *)
(*                                                                           *)
(* "deadletter": a replay locks the row of its run and then a lock of the    *)
(* whole project (a usage limit or a rate limit bucket of the run it makes). *)
(*                                                                           *)
(* "assign": every role assignment takes the project's admin lock; one that  *)
(* adds a member takes the member limit lock first.                          *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Requests,  \* bulk requests
          Rows,      \* numbers: dead letter runs, in the order of their ids
          Items,     \* items of one request
          Shape,     \* "deadletter" or "assign"
          LockFirst  \* FALSE: no lock is taken before the first item

Project == 100  \* the project-wide lock of a replay
Members == 101  \* the member limit lock
Admins  == 102  \* the project admin lock

Lists(S, n) == [1..n -> S]
Distinct(f) == \A i, j \in DOMAIN f : i # j => f[i] # f[j]
RECURSIVE Ascending(_)
Ascending(S) == IF S = {} THEN <<>>
                ELSE LET least == CHOOSE x \in S : \A y \in S : x <= y
                     IN <<least>> \o Ascending(S \ {least})
Range(f) == { f[i] : i \in DOMAIN f }

RECURSIVE Flatten(_)
Flatten(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Flatten(Tail(ss))

(* The locks a replay takes: its items go in the order of the run ids, and   *)
(* before the first it locks every run row in that order.                    *)
Replay(sent) ==
  LET ids == Ascending(Range(sent))
      items == Flatten([i \in DOMAIN ids |-> <<ids[i], Project>>])
  IN IF LockFirst THEN ids \o items ELSE items

(* The locks a bulk assign takes: the member lock before the first item.     *)
Assign(sent) ==
  LET items == Flatten([i \in DOMAIN sent |-> IF sent[i] THEN <<Members, Admins>> ELSE <<Admins>>])
  IN IF LockFirst THEN <<Members>> \o items ELSE items

VARIABLES program,  \* the locks each request takes, in order
          next,     \* the lock each request is at
          held,     \* what each request holds
          finished  \* requests that committed

vars == <<program, next, held, finished>>

Init ==
  /\ IF Shape = "deadletter"
     THEN \E sent \in [Requests -> { f \in Lists(Rows, Items) : Distinct(f) }] :
            program = [r \in Requests |-> Replay(sent[r])]
     ELSE \E sent \in [Requests -> Lists(BOOLEAN, Items)] :
            program = [r \in Requests |-> Assign(sent[r])]
  /\ next = [r \in Requests |-> 1]
  /\ held = [r \in Requests |-> {}]
  /\ finished = {}

Pending(r) == r \notin finished /\ next[r] <= Len(program[r])
Want(r) == program[r][next[r]]
Holder(l) == { r \in Requests : l \in held[r] }

(* A row lock or an advisory lock: taken when free, kept when already held.  *)
Take(r) ==
  /\ Pending(r) /\ Holder(Want(r)) \subseteq {r}
  /\ held' = [held EXCEPT ![r] = @ \cup {Want(r)}]
  /\ next' = [next EXCEPT ![r] = @ + 1]
  /\ UNCHANGED <<program, finished>>

Commit(r) ==
  /\ r \notin finished /\ next[r] > Len(program[r])
  /\ held' = [held EXCEPT ![r] = {}]
  /\ finished' = finished \cup {r}
  /\ UNCHANGED <<program, next>>

Done == finished = Requests /\ UNCHANGED vars

Next == (\E r \in Requests : Take(r) \/ Commit(r)) \/ Done

Spec == Init /\ [][Next]_vars

Blocked(r) == Pending(r) /\ Holder(Want(r)) \ {r} # {}

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ Blocked(from)
  /\ \E h \in Holder(Want(from)) \ {from} :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

TypeOK == finished \subseteq Requests

(* No request waits in a cycle, which Postgres would break by failing one.   *)
NoDeadlock == \A r \in Requests : ~Reaches(r, r, {r})
=============================================================================
