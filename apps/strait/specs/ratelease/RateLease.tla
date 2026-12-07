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
(* expires, or when Redis loses it.                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Nodes,
  Limit,        \* requests one window allows
  Slice,        \* the most one lease may take
  Window,       \* ticks a Redis key lives
  MaxTime,
  MaxForgets,   \* times Redis may lose the key
  DeadlineFrom, \* "send": a lease ends send time + TTL; "reply": reply time + TTL
  Reserve       \* Redis counts the whole slice, or only the request asking

ASSUME DeadlineFrom \in {"send", "reply"}

VARIABLES
  now,
  count,     \* the Redis counter
  ends,      \* when the Redis key expires; 0 while there is no key
  forgets,
  admitted,  \* requests let through in the current window
  node

vars == <<now, count, ends, forgets, admitted, node>>

Idle == [state |-> "idle", tokens |-> 0, deadline |-> 0, sentAt |-> 0, grant |-> 0, ttl |-> 0]

Min(a, b) == IF a < b THEN a ELSE b

Init ==
  /\ now = 1
  /\ count = 0
  /\ ends = 0
  /\ forgets = 0
  /\ admitted = 0
  /\ node = [n \in Nodes |-> Idle]

Usable(n) == node[n].tokens > 0 /\ now < node[n].deadline

Spend(n) ==
  /\ Usable(n)
  /\ node' = [node EXCEPT ![n].tokens = @ - 1]
  /\ admitted' = admitted + 1
  /\ UNCHANGED <<now, count, ends, forgets>>

\* One refill at a time per node, and only once the slice is used up or over.
Send(n) ==
  /\ node[n].state = "idle"
  /\ ~Usable(n)
  /\ node' = [node EXCEPT ![n] = [Idle EXCEPT !.state = "sent", !.sentAt = now]]
  /\ UNCHANGED <<now, count, ends, forgets, admitted>>

\* The script. `want` is whatever the node's sizing asked for: safety does not
\* depend on how slices are sized. The asking request is counted here.
Execute(n, want) ==
  /\ node[n].state = "sent"
  /\ LET left == Limit - count
         grant == Min(want, left)
         expires == IF ends = 0 THEN now + Window ELSE ends
     IN
       /\ count' = count + (IF Reserve THEN grant ELSE Min(grant, 1))
       /\ ends' = expires
       /\ admitted' = admitted + Min(grant, 1)
       /\ node' = [node EXCEPT ![n].state = "answered", ![n].grant = grant,
                                ![n].ttl = expires - now]
  /\ UNCHANGED <<now, forgets>>

Reply(n) ==
  /\ node[n].state = "answered"
  /\ node' = [node EXCEPT ![n] = [Idle EXCEPT
       !.tokens = IF node[n].grant = 0 THEN 0 ELSE node[n].grant - 1,
       !.deadline = (IF DeadlineFrom = "send" THEN node[n].sentAt ELSE now) + node[n].ttl]]
  /\ UNCHANGED <<now, count, ends, forgets, admitted>>

\* The call timed out after Redis ran it: the slice is counted and never used.
LoseReply(n) ==
  /\ node[n].state = "answered"
  /\ node' = [node EXCEPT ![n] = Idle]
  /\ UNCHANGED <<now, count, ends, forgets, admitted>>

NewWindow ==
  /\ count' = 0
  /\ ends' = 0
  /\ admitted' = 0

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ IF ends # 0 /\ now + 1 >= ends
     THEN NewWindow
     ELSE UNCHANGED <<count, ends, admitted>>
  /\ UNCHANGED <<forgets, node>>

\* A restart without persistence, a failover or an eviction.
Forget ==
  /\ forgets < MaxForgets
  /\ ends # 0
  /\ forgets' = forgets + 1
  /\ NewWindow
  /\ UNCHANGED <<now, node>>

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

TypeOK ==
  /\ now \in 1..MaxTime
  /\ count \in 0..Limit
  /\ ends \in 0..(MaxTime + Window)
  /\ forgets \in 0..MaxForgets
  /\ admitted \in Nat
  /\ \A n \in Nodes :
       /\ node[n].state \in {"idle", "sent", "answered"}
       /\ node[n].tokens \in 0..Slice

\* While Redis keeps the key, no window lets through more than the limit.
NeverOverLimit == admitted <= Limit

\* Whatever Redis loses, the overshoot is at most one slice per node.
NeverOverByMoreThanASliceANode == admitted <= Limit + Cardinality(Nodes) * Slice

\* The bound is not vacuous: this must be violated.
NeverOverLimitWhenForgotten == forgets > 0 => admitted <= Limit
====
