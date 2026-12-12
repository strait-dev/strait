---- MODULE Wake ----
(*
 The wake a committed write owes its listener (the outbox relay, or idle
 executors), sent after the commit by the node that wrote, coalesced, and backed
 by the listener's poll.

 ClearFirst: the sender takes what is owed before it sends. FALSE clears what is
 owed when the send returns, which also drops the writes recorded meanwhile.
 Poll: the listener also looks for work on a timer.
*)
EXTENDS FiniteSets

CONSTANTS Writes, Nodes, ClearFirst, Poll

VARIABLES
  state,      \* of each write: open, committed or aborted
  node,       \* the node a committed write was made on
  settling,   \* committed writes the node has not yet recorded a wake for
  owed,       \* per node, the writes waiting for the next NOTIFY
  batch,      \* per node, the writes the NOTIFY in flight is for
  sender,     \* per node: idle, taken (not yet on the server) or sent
  alive,
  queued,     \* a notification is waiting at the listener
  listener,   \* waiting, or woken: a pass is still to take its snapshot
  seen,       \* writes the listener has picked up
  lost        \* writes whose wake can no longer arrive

vars == <<state, node, settling, owed, batch, sender, alive, queued, listener, seen, lost>>

NoNode == "none"

TypeOK ==
  /\ state \in [Writes -> {"open", "committed", "aborted"}]
  /\ node \in [Writes -> Nodes \cup {NoNode}]
  /\ settling \subseteq Writes
  /\ owed \in [Nodes -> SUBSET Writes]
  /\ batch \in [Nodes -> SUBSET Writes]
  /\ sender \in [Nodes -> {"idle", "taken", "sent"}]
  /\ alive \in [Nodes -> BOOLEAN]
  /\ queued \in BOOLEAN
  /\ listener \in {"waiting", "woken"}
  /\ seen \subseteq Writes
  /\ lost \subseteq Writes

Init ==
  /\ state = [w \in Writes |-> "open"]
  /\ node = [w \in Writes |-> NoNode]
  /\ settling = {}
  /\ owed = [n \in Nodes |-> {}]
  /\ batch = [n \in Nodes |-> {}]
  /\ sender = [n \in Nodes |-> "idle"]
  /\ alive = [n \in Nodes |-> TRUE]
  /\ queued = FALSE
  /\ listener = "waiting"
  /\ seen = {}
  /\ lost = {}

Commit(w, n) ==
  /\ state[w] = "open"
  /\ alive[n]
  /\ state' = [state EXCEPT ![w] = "committed"]
  /\ node' = [node EXCEPT ![w] = n]
  /\ settling' = settling \cup {w}
  /\ UNCHANGED <<owed, batch, sender, alive, queued, listener, seen, lost>>

\* A rolled-back transaction records nothing: its notice is dropped.
Abort(w) ==
  /\ state[w] = "open"
  /\ state' = [state EXCEPT ![w] = "aborted"]
  /\ UNCHANGED <<node, settling, owed, batch, sender, alive, queued, listener, seen, lost>>

Settle(w) ==
  /\ w \in settling
  /\ settling' = settling \ {w}
  /\ owed' = [owed EXCEPT ![node[w]] = @ \cup {w}]
  /\ UNCHANGED <<state, node, batch, sender, alive, queued, listener, seen, lost>>

Take(n) ==
  /\ alive[n]
  /\ sender[n] = "idle"
  /\ owed[n] # {}
  /\ sender' = [sender EXCEPT ![n] = "taken"]
  /\ batch' = [batch EXCEPT ![n] = owed[n]]
  /\ owed' = IF ClearFirst THEN [owed EXCEPT ![n] = {}] ELSE owed
  /\ UNCHANGED <<state, node, settling, alive, queued, listener, seen, lost>>

Notify(n) ==
  /\ sender[n] = "taken"
  /\ sender' = [sender EXCEPT ![n] = "sent"]
  /\ queued' = TRUE
  /\ UNCHANGED <<state, node, settling, owed, batch, alive, listener, seen, lost>>

Reply(n) ==
  /\ sender[n] = "sent"
  /\ sender' = [sender EXCEPT ![n] = "idle"]
  /\ batch' = [batch EXCEPT ![n] = {}]
  /\ owed' = IF ClearFirst THEN owed ELSE [owed EXCEPT ![n] = {}]
  /\ UNCHANGED <<state, node, settling, alive, queued, listener, seen, lost>>

\* The NOTIFY fails, and what it was for is owed again.
Fail(n) ==
  /\ sender[n] = "taken"
  /\ sender' = [sender EXCEPT ![n] = "idle"]
  /\ owed' = [owed EXCEPT ![n] = @ \cup batch[n]]
  /\ batch' = [batch EXCEPT ![n] = {}]
  /\ UNCHANGED <<state, node, settling, alive, queued, listener, seen, lost>>

Crash(n) ==
  /\ alive[n]
  /\ alive' = [alive EXCEPT ![n] = FALSE]
  /\ lost' = lost \cup owed[n]
                  \cup (IF sender[n] = "taken" THEN batch[n] ELSE {})
                  \cup {w \in settling : node[w] = n}
  /\ settling' = {w \in settling : node[w] # n}
  /\ owed' = [owed EXCEPT ![n] = {}]
  /\ batch' = [batch EXCEPT ![n] = {}]
  /\ sender' = [sender EXCEPT ![n] = "idle"]
  /\ UNCHANGED <<state, node, queued, listener, seen>>

Receive ==
  /\ listener = "waiting"
  /\ queued
  /\ listener' = "woken"
  /\ queued' = FALSE
  /\ UNCHANGED <<state, node, settling, owed, batch, sender, alive, seen, lost>>

Tick ==
  /\ Poll
  /\ listener = "waiting"
  /\ listener' = "woken"
  /\ UNCHANGED <<state, node, settling, owed, batch, sender, alive, queued, seen, lost>>

\* One pass takes a snapshot. A pass that found work runs again at once.
Pass ==
  /\ listener = "woken"
  /\ LET found == {w \in Writes : state[w] = "committed"} \ seen IN
       /\ seen' = seen \cup found
       /\ listener' = IF found = {} THEN "waiting" ELSE "woken"
  /\ UNCHANGED <<state, node, settling, owed, batch, sender, alive, queued, lost>>

Next ==
  \/ \E w \in Writes : Abort(w) \/ Settle(w)
  \/ \E w \in Writes, n \in Nodes : Commit(w, n)
  \/ \E n \in Nodes : Take(n) \/ Notify(n) \/ Reply(n) \/ Fail(n) \/ Crash(n)
  \/ Receive
  \/ Tick
  \/ Pass

Fairness ==
  /\ \A w \in Writes : WF_vars(Settle(w))
  /\ \A n \in Nodes : WF_vars(Take(n)) /\ WF_vars(Notify(n)) /\ WF_vars(Reply(n))
  /\ WF_vars(Receive)
  /\ WF_vars(Tick)
  /\ WF_vars(Pass)

Spec == Init /\ [][Next]_vars /\ Fairness

\* Unless its node died, a committed write that the listener has not picked up
\* has a wake on the way.
WakeOnTheWay ==
  \A w \in Writes :
    (state[w] = "committed" /\ w \notin seen /\ w \notin lost) =>
      \/ w \in settling
      \/ w \in owed[node[w]]
      \/ sender[node[w]] = "taken" /\ w \in batch[node[w]]
      \/ queued
      \/ listener = "woken"

\* Only committed writes ever owe a wake.
NoWakeWithoutCommit ==
  \A n \in Nodes : \A w \in owed[n] \cup batch[n] : state[w] = "committed"

\* Whatever happens to the wake, every committed write is picked up.
PickedUp == \A w \in Writes : (state[w] = "committed") ~> (w \in seen)
====
