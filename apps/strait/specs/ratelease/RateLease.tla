---- MODULE RateLease ----
(***************************************************************************)
(* One rate limit key counted in a fixed window in Redis, and several API  *)
(* nodes that each lease a slice of it and admit requests from the slice.  *)
(*                                                                         *)
(* Redis counts a lease before the node uses it, so what one window lets   *)
(* through is bounded by what Redis handed out in it. The one thing that   *)
(* can carry a request into the next window is a node spending a lease     *)
(* after the window it came from ended.                                    *)
(*                                                                         *)
(* A window here is the life of the Redis key. It ends when the key        *)
(* expires, or early: Redis loses it, or the Redis clock jumps forward. A  *)
(* node cannot see an early end without asking, so it spends a slice only  *)
(* for Confirm ticks after a call that found the slice's window open.      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Nodes,
  Limit,        \* requests one window allows
  Slice,        \* the most one lease may take
  Window,       \* ticks a Redis key lives
  MaxTime,
  MaxForgets,   \* times a key may end early
  Confirm,      \* ticks a slice may be spent before Redis is asked again
  Lag,          \* the promise: ticks a slice may be spent after its window ended
  CheckWindow,  \* the script keeps a slice only if its window is the open one
  DeadlineFrom, \* "send": a lease ends send time + TTL; "reply": reply time + TTL
  Reserve       \* Redis counts the whole slice, or only the request asking

ASSUME DeadlineFrom \in {"send", "reply"}

VARIABLES
  now,
  count,     \* the Redis counter
  ends,      \* when the Redis key expires; 0 while there is no key
  forgets,
  win,       \* the id of the open window, or of the next one while there is no key
  closedAt,  \* when each window ended; 0 while it has not
  admitted,  \* requests let through in the current window
  total,     \* requests let through in all
  late,      \* a request was admitted from a window that had ended Lag ticks before
  node

vars == <<now, count, ends, forgets, win, closedAt, admitted, total, late, node>>

Windows == 0..(MaxTime + MaxForgets)

Idle == [state |-> "idle", tokens |-> 0, window |-> 0, deadline |-> 0, confirmed |-> 0,
         sentAt |-> 0, grant |-> 0, grantWindow |-> 0, ttl |-> 0, kept |-> FALSE]

Min(a, b) == IF a < b THEN a ELSE b

Init ==
  /\ now = 1
  /\ count = 0
  /\ ends = 0
  /\ forgets = 0
  /\ win = 0
  /\ closedAt = [w \in Windows |-> 0]
  /\ admitted = 0
  /\ total = 0
  /\ late = FALSE
  /\ node = [n \in Nodes |-> Idle]

Usable(n) ==
  /\ node[n].tokens > 0
  /\ now < node[n].deadline
  /\ now < node[n].confirmed

Spend(n) ==
  /\ node[n].state = "idle"
  /\ Usable(n)
  /\ node' = [node EXCEPT ![n].tokens = @ - 1]
  /\ admitted' = admitted + 1
  /\ total' = total + 1
  /\ late' = (late \/ (closedAt[node[n].window] # 0
                       /\ now >= closedAt[node[n].window] + Lag))
  /\ UNCHANGED <<now, count, ends, forgets, win, closedAt>>

\* One call at a time per node: the slice is used up, over, or has not been
\* confirmed for too long. A slice whose window is over is dropped.
Send(n) ==
  /\ node[n].state = "idle"
  /\ ~Usable(n)
  /\ node' = [node EXCEPT ![n] =
       IF node[n].tokens > 0 /\ now < node[n].deadline
       THEN [@ EXCEPT !.state = "sent", !.sentAt = now]
       ELSE [Idle EXCEPT !.state = "sent", !.sentAt = now]]
  /\ UNCHANGED <<now, count, ends, forgets, win, closedAt, admitted, total, late>>

\* The script. A node that holds tokens names their window; while that window is
\* the open one nothing is counted. Otherwise it leases, and the asking request is
\* counted here. `want` is whatever the node's sizing asked for: safety does not
\* depend on how slices are sized.
Execute(n, want) ==
  /\ node[n].state = "sent"
  /\ IF node[n].tokens > 0 /\ ends # 0 /\ (CheckWindow => node[n].window = win)
     THEN
       /\ node' = [node EXCEPT ![n].state = "answered", ![n].kept = TRUE,
                                ![n].ttl = ends - now]
       /\ UNCHANGED <<count, ends, admitted, total>>
     ELSE
       LET left == Limit - count
           grant == Min(want, left)
           expires == IF ends = 0 THEN now + Window ELSE ends
       IN
         /\ count' = count + (IF Reserve THEN grant ELSE Min(grant, 1))
         /\ ends' = expires
         /\ admitted' = admitted + Min(grant, 1)
         /\ total' = total + Min(grant, 1)
         /\ node' = [node EXCEPT ![n].state = "answered", ![n].kept = FALSE,
                                  ![n].grant = grant, ![n].grantWindow = win,
                                  ![n].ttl = expires - now]
  /\ UNCHANGED <<now, forgets, win, closedAt, late>>

Reply(n) ==
  /\ node[n].state = "answered"
  /\ node' = [node EXCEPT ![n] = [Idle EXCEPT
       !.tokens = IF node[n].kept THEN node[n].tokens
                  ELSE IF node[n].grant = 0 THEN 0 ELSE node[n].grant - 1,
       !.window = IF node[n].kept THEN node[n].window ELSE node[n].grantWindow,
       !.deadline = (IF DeadlineFrom = "send" THEN node[n].sentAt ELSE now) + node[n].ttl,
       !.confirmed = node[n].sentAt + Confirm]]
  /\ UNCHANGED <<now, count, ends, forgets, win, closedAt, admitted, total, late>>

\* The call timed out after Redis ran it: a new slice is counted and never used,
\* and a slice already held stays unconfirmed.
LoseReply(n) ==
  /\ node[n].state = "answered"
  /\ node' = [node EXCEPT ![n].state = "idle", ![n].grant = 0, ![n].grantWindow = 0,
                          ![n].ttl = 0, ![n].kept = FALSE]
  /\ UNCHANGED <<now, count, ends, forgets, win, closedAt, admitted, total, late>>

NewWindow(at) ==
  /\ count' = 0
  /\ ends' = 0
  /\ admitted' = 0
  /\ win' = win + 1
  /\ closedAt' = [closedAt EXCEPT ![win] = at]

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ IF ends # 0 /\ now + 1 >= ends
     THEN NewWindow(now + 1)
     ELSE UNCHANGED <<count, ends, admitted, win, closedAt>>
  /\ UNCHANGED <<forgets, total, late, node>>

\* A restart without persistence, a failover, an eviction, or the Redis clock
\* jumping forward past the key's expiry.
Forget ==
  /\ forgets < MaxForgets
  /\ ends # 0
  /\ forgets' = forgets + 1
  /\ NewWindow(now)
  /\ UNCHANGED <<now, total, late, node>>

Next ==
  \/ Tick
  \/ Forget
  \/ \E n \in Nodes :
       \/ Spend(n)
       \/ Send(n)
       \/ \E want \in 1..Slice : Execute(n, want)
       \/ Reply(n)
       \/ LoseReply(n)

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Nodes)

TypeOK ==
  /\ now \in 1..MaxTime
  /\ count \in 0..Limit
  /\ ends \in 0..(MaxTime + Window)
  /\ forgets \in 0..MaxForgets
  /\ win \in Windows
  /\ admitted \in Nat
  /\ total \in Nat
  /\ late \in BOOLEAN
  /\ \A n \in Nodes :
       /\ node[n].state \in {"idle", "sent", "answered"}
       /\ node[n].tokens \in 0..Slice
       /\ node[n].window \in Windows

\* While Redis keeps the key, no window lets through more than the limit.
NeverOverLimit == admitted <= Limit

\* Whatever Redis loses, the overshoot is at most one slice per node.
NeverOverByMoreThanASliceANode == admitted <= Limit + Cardinality(Nodes) * Slice

\* Every admitted request was counted in some window, early ends or not.
NeverMoreThanTheLimitPerWindow == total <= Limit * (win + 1)

\* A slice of a window that ended early is spent for less than Lag ticks more.
NeverSpentLongAfterItsWindow == ~late

\* The bound is not vacuous: this must be violated.
NeverOverLimitWhenForgotten == forgets > 0 => admitted <= Limit
====
