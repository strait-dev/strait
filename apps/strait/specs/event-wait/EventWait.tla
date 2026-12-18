------------------------------ MODULE EventWait ------------------------------
(* One event on a key and the waits that runs open on that key. The sender stores the event and a
   delivery timer and takes no lock. The timer leader delivers it in blocks. A wait that opens looks
   for the event itself. An event, a timeout and a cancel race for each wait, and any of them can
   die before its commit. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Barrier,   \* TRUE: a delivery waits for the transactions that are opening a wait on the key
  Recheck,   \* TRUE: what ends a wait reads it again under the lock of its run
  OneCommit, \* TRUE: the delivery moves its cursor in the transaction that ends the waits
  HandCloses \* TRUE: an operator who skips or completes the step of a wait closes the wait with it

\* The waits 1 and 2 are of one run, and the wait 3 is of another. Their ids are in this order.
Waits == 1..3
RunOf(w) == IF w = 3 THEN "b" ELSE "a"
Runs == {"a", "b"}
None == 0

VARIABLES
  open,       \* per wait: "no", "locked" (its transaction has the key), "written", "waiting" or an end
  seen,       \* per wait: its insert read the event, so it commits with a match timer
  match,      \* the waits with a match timer
  stored,     \* the event is stored
  due,        \* the event has its delivery timer
  cursor,     \* the last wait the deliveries looked at
  holding,    \* the block a delivery has read, or None
  ends,       \* per wait: how many times it ended
  uses,       \* per run: how many of its waits took the event
  over,       \* the waits whose step an operator ended by hand
  opens,      \* how many more opening transactions may die
  kills       \* how many more deliveries may die

vars == <<open, seen, match, stored, due, cursor, holding, ends, uses, over, opens, kills>>

Ended == {"received", "overdue", "canceled"}

Init ==
  /\ open = [w \in Waits |-> "no"]
  /\ seen = [w \in Waits |-> FALSE]
  /\ match = {}
  /\ stored = FALSE
  /\ due = FALSE
  /\ cursor = 0
  /\ holding = None
  /\ ends = [w \in Waits |-> 0]
  /\ uses = [r \in Runs |-> 0]
  /\ over = {}
  /\ opens = 1
  /\ kills = 1

MayUse(w) == stored /\ uses[RunOf(w)] = 0

\* store.SendKeyEvent: the event and its timer in one statement.
Send ==
  /\ ~stored
  /\ stored' = TRUE
  /\ due' = TRUE
  /\ UNCHANGED <<over, open, seen, match, cursor, holding, ends, uses, opens, kills>>

\* store.CreateEventTrigger: the shared lock of the key, then one statement that inserts the wait and
\* reads what is committed at that moment, then the commit.
TakeKey(w) ==
  /\ open[w] = "no"
  /\ open' = [open EXCEPT ![w] = "locked"]
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, holding, ends, uses, opens, kills>>

Insert(w) ==
  /\ open[w] = "locked"
  /\ open' = [open EXCEPT ![w] = "written"]
  /\ seen' = [seen EXCEPT ![w] = MayUse(w)]
  /\ UNCHANGED <<over, match, stored, due, cursor, holding, ends, uses, opens, kills>>

CommitOpen(w) ==
  /\ open[w] = "written"
  /\ open' = [open EXCEPT ![w] = "waiting"]
  /\ match' = IF seen[w] THEN match \cup {w} ELSE match
  /\ UNCHANGED <<over, seen, stored, due, cursor, holding, ends, uses, opens, kills>>

AbortOpen(w) ==
  /\ open[w] \in {"locked", "written"}
  /\ opens > 0
  /\ opens' = opens - 1
  /\ open' = [open EXCEPT ![w] = "no"]
  /\ seen' = [seen EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<over, match, stored, due, cursor, holding, ends, uses, kills>>

Opening == {w \in Waits : open[w] \in {"locked", "written"}}

\* store.NextWaitsOfEvents reads the next block, here of one wait. The barrier is passed before the
\* first block only: a wait that takes the key after it reads the event itself.
Reachable == {w \in Waits : open[w] = "waiting" /\ w > cursor /\ MayUse(w)}
First(S) == CHOOSE w \in S : \A o \in S : w <= o

ReadBlock ==
  /\ due
  /\ holding = None
  /\ (Barrier /\ cursor = 0) => Opening = {}
  /\ IF Reachable = {}
     THEN /\ due' = FALSE
          /\ UNCHANGED <<holding, cursor>>
     ELSE /\ holding' = First(Reachable)
          /\ cursor' = IF OneCommit THEN cursor ELSE First(Reachable)
          /\ UNCHANGED due
  /\ UNCHANGED <<over, open, seen, match, stored, ends, uses, opens, kills>>

Receive(w) ==
  /\ open' = [open EXCEPT ![w] = "received"]
  /\ ends' = [ends EXCEPT ![w] = @ + 1]
  /\ uses' = [uses EXCEPT ![RunOf(w)] = @ + 1]

\* TimerDriver.matchEvents: under the lock of the run, the wait takes the event if it still may.
\* The cursor, the timer and the end of the wait commit together.
CommitBlock ==
  /\ holding # None
  /\ IF ~Recheck \/ (open[holding] = "waiting" /\ MayUse(holding))
     THEN Receive(holding)
     ELSE UNCHANGED <<open, ends, uses>>
  /\ cursor' = holding
  /\ holding' = None
  /\ UNCHANGED <<over, seen, match, stored, due, opens, kills>>

KillDelivery ==
  /\ holding # None
  /\ kills > 0
  /\ kills' = kills - 1
  /\ holding' = None
  /\ UNCHANGED <<over, open, seen, match, stored, due, cursor, ends, uses, opens>>

\* The event_match timer of one wait.
FireMatch(w) ==
  /\ w \in match
  /\ match' = match \ {w}
  /\ IF open[w] = "waiting" /\ MayUse(w) THEN Receive(w) ELSE UNCHANGED <<open, ends, uses>>
  /\ UNCHANGED <<over, seen, stored, due, cursor, holding, opens, kills>>

\* The event_timeout timer takes a stored event first.
TimeOut(w) ==
  /\ open[w] = "waiting"
  /\ IF MayUse(w)
     THEN Receive(w)
     ELSE /\ open' = [open EXCEPT ![w] = "overdue"]
          /\ ends' = [ends EXCEPT ![w] = @ + 1]
          /\ UNCHANGED uses
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, holding, opens, kills>>

Cancel(w) ==
  /\ open[w] = "waiting"
  /\ open' = [open EXCEPT ![w] = "canceled"]
  /\ ends' = [ends EXCEPT ![w] = @ + 1]
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, holding, uses, opens, kills>>

\* StepCallback.SkipStep and ForceCompleteStep, and the skip of the steps after a failed one: the step of the wait
\* ends without its event.
EndByHand(w) ==
  /\ open[w] = "waiting" /\ w \notin over
  /\ over' = over \cup {w}
  /\ IF HandCloses
     THEN /\ open' = [open EXCEPT ![w] = "canceled"]
          /\ ends' = [ends EXCEPT ![w] = @ + 1]
     ELSE UNCHANGED <<open, ends>>
  /\ UNCHANGED <<seen, match, stored, due, cursor, holding, uses, opens, kills>>

Next ==
  \/ Send \/ ReadBlock \/ CommitBlock \/ KillDelivery
  \/ \E w \in Waits :
       TakeKey(w) \/ Insert(w) \/ CommitOpen(w) \/ AbortOpen(w) \/ FireMatch(w) \/ TimeOut(w) \/ Cancel(w) \/ EndByHand(w)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ open \in [Waits -> {"no", "locked", "written", "waiting"} \cup Ended]
  /\ seen \in [Waits -> BOOLEAN]
  /\ match \subseteq Waits
  /\ stored \in BOOLEAN
  /\ due \in BOOLEAN
  /\ cursor \in 0..3
  /\ holding \in 0..3
  /\ ends \in [Waits -> Nat]
  /\ uses \in [Runs -> Nat]
  /\ over \subseteq Waits
  /\ opens \in 0..1
  /\ kills \in 0..1

\* An event, a timeout and a cancel of one wait have one winner.
OneWinner == \A w \in Waits : ends[w] <= 1

\* A run takes the event for one of its waits only.
UsedOnce == \A r \in Runs : uses[r] <= 1

\* The event is for a step that still waits: one that ended by hand does not use it up for its run.
LiveWaitTakesIt == \A w \in over : open[w] # "received"

\* Once nothing is left to deliver, no open wait is left that may take the event.
NothingMissed ==
  (stored /\ ~due /\ holding = None) =>
    \A w \in Waits : (open[w] = "waiting" /\ w \notin match) => ~MayUse(w)
=============================================================================
