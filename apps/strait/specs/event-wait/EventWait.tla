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

\* The waits 2 and 3 are steps of one pipeline run, and the wait 1 is of a job run. Their ids are in this
\* order, which is not the order they open in: the id of a step's wait begins with a word.
Waits == 1..3
RunOf(w) == IF w = 1 THEN "b" ELSE "a"
Runs == {"a", "b"}

VARIABLES
  open,       \* per wait: "no", "locked" (its transaction has the key), "written", "waiting" or an end
  seen,       \* per wait: its insert read the event, so it commits with a match timer
  match,      \* the waits with a match timer
  stored,     \* the event is stored
  due,        \* the event has its delivery timer
  cursor,     \* the last wait the deliveries looked at
  reading,    \* a delivery has read a block and not committed
  block,      \* the waits of that block
  last,       \* the block is the last one, so its commit delivers the event
  failed,     \* the delivery failed before, which its timer counts
  ends,       \* per wait: how many times it ended
  uses,       \* per run: how many of its waits took the event
  over,       \* the waits whose step an operator ended by hand
  opens,      \* how many more opening transactions may die
  kills       \* how many more deliveries may die

delivery == <<reading, block, last, failed>>

vars == <<open, seen, match, stored, due, cursor, delivery, ends, uses, over, opens, kills>>

Ended == {"received", "overdue", "canceled"}

Init ==
  /\ open = [w \in Waits |-> "no"]
  /\ seen = [w \in Waits |-> FALSE]
  /\ match = {}
  /\ stored = FALSE
  /\ due = FALSE
  /\ cursor = 0
  /\ reading = FALSE
  /\ block = {}
  /\ last = FALSE
  /\ failed = FALSE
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
  /\ UNCHANGED <<over, open, seen, match, cursor, delivery, ends, uses, opens, kills>>

\* store.CreateEventTrigger: the shared lock of the key, then one statement that inserts the wait and
\* reads what is committed at that moment, then the commit.
TakeKey(w) ==
  /\ open[w] = "no"
  /\ open' = [open EXCEPT ![w] = "locked"]
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, delivery, ends, uses, opens, kills>>

Insert(w) ==
  /\ open[w] = "locked"
  /\ open' = [open EXCEPT ![w] = "written"]
  /\ seen' = [seen EXCEPT ![w] = MayUse(w)]
  /\ UNCHANGED <<over, match, stored, due, cursor, delivery, ends, uses, opens, kills>>

CommitOpen(w) ==
  /\ open[w] = "written"
  /\ open' = [open EXCEPT ![w] = "waiting"]
  /\ match' = IF seen[w] THEN match \cup {w} ELSE match
  /\ UNCHANGED <<over, seen, stored, due, cursor, delivery, ends, uses, opens, kills>>

AbortOpen(w) ==
  /\ open[w] \in {"locked", "written"}
  /\ opens > 0
  /\ opens' = opens - 1
  /\ open' = [open EXCEPT ![w] = "no"]
  /\ seen' = [seen EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<over, match, stored, due, cursor, delivery, ends, uses, kills>>

Opening == {w \in Waits : open[w] \in {"locked", "written"}}

\* store.NextWaitsOfEvents reads the next block, of any size here. The barrier is passed before the
\* first block only: a wait that takes the key after it reads the event itself. The event is delivered
\* with the block that leaves no wait.
Reachable == {w \in Waits : open[w] = "waiting" /\ w > cursor /\ MayUse(w)}
LastOf(S) == IF S = {} THEN cursor ELSE CHOOSE w \in S : \A o \in S : w >= o

ReadBlock ==
  /\ due
  /\ ~reading
  /\ (Barrier /\ cursor = 0) => Opening = {}
  /\ \E next \in SUBSET Reachable :
       /\ \A w \in next, o \in Reachable \ next : w < o
       /\ next = {} => Reachable = {}
       /\ \E final \in {TRUE, FALSE} :
            /\ final => next = Reachable
            /\ ~final => next # {}
            /\ block' = next
            /\ last' = final
            /\ IF OneCommit THEN UNCHANGED <<cursor, due>> ELSE cursor' = LastOf(next) /\ due' = ~final
  /\ reading' = TRUE
  /\ UNCHANGED <<over, open, seen, match, stored, failed, ends, uses, opens, kills>>

Receive(taken) ==
  /\ open' = [w \in Waits |-> IF w \in taken THEN "received" ELSE open[w]]
  /\ ends' = [w \in Waits |-> IF w \in taken THEN ends[w] + 1 ELSE ends[w]]
  /\ uses' = [r \in Runs |-> uses[r] + Cardinality({w \in taken : RunOf(w) = r})]

\* One wait of each run in the set. The code takes the one that has been open longest.
OneOfEachRun(S) ==
  {taken \in SUBSET S :
     /\ \A w, o \in taken : RunOf(w) = RunOf(o) => w = o
     /\ \A w \in S : \E o \in taken : RunOf(o) = RunOf(w)}

\* TimerDriver.matchEvents: under the locks of the runs, the waits of the block that still may take the
\* event. The cursor, the timer and the ends of the waits commit together. A delivery that failed
\* before ends no wait: it gives each wait a match timer, so one run that cannot move holds back
\* nothing but its own wait.
CommitBlock ==
  /\ reading
  /\ LET mayTake == IF Recheck THEN {w \in block : open[w] = "waiting" /\ MayUse(w)} ELSE block
     IN IF failed
        THEN /\ match' = match \cup {w \in block : open[w] = "waiting"}
             /\ UNCHANGED <<open, ends, uses>>
        ELSE /\ \E taken \in OneOfEachRun(mayTake) : Receive(taken)
             /\ UNCHANGED match
  /\ cursor' = IF OneCommit THEN LastOf(block) ELSE cursor
  /\ due' = IF OneCommit THEN ~last ELSE due
  /\ reading' = FALSE /\ block' = {} /\ last' = FALSE /\ failed' = FALSE
  /\ UNCHANGED <<over, seen, stored, opens, kills>>

\* The leader dies, or the transaction fails. The timer counts a failure in a later transaction.
KillDelivery ==
  /\ reading
  /\ kills > 0
  /\ kills' = kills - 1
  /\ reading' = FALSE /\ block' = {} /\ last' = FALSE
  /\ failed' \in {failed, due}
  /\ UNCHANGED <<over, open, seen, match, stored, due, cursor, ends, uses, opens>>

\* The event_match timer of one wait.
FireMatch(w) ==
  /\ w \in match
  /\ match' = match \ {w}
  /\ IF open[w] = "waiting" /\ MayUse(w) THEN Receive({w}) ELSE UNCHANGED <<open, ends, uses>>
  /\ UNCHANGED <<over, seen, stored, due, cursor, delivery, opens, kills>>

\* The event_timeout timer takes a stored event first.
TimeOut(w) ==
  /\ open[w] = "waiting"
  /\ IF MayUse(w)
     THEN Receive({w})
     ELSE /\ open' = [open EXCEPT ![w] = "overdue"]
          /\ ends' = [ends EXCEPT ![w] = @ + 1]
          /\ UNCHANGED uses
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, delivery, opens, kills>>

Cancel(w) ==
  /\ open[w] = "waiting"
  /\ open' = [open EXCEPT ![w] = "canceled"]
  /\ ends' = [ends EXCEPT ![w] = @ + 1]
  /\ UNCHANGED <<over, seen, match, stored, due, cursor, delivery, uses, opens, kills>>

\* StepCallback.SkipStep and ForceCompleteStep, and the skip of the steps after a failed one: the step of the wait
\* ends without its event.
EndByHand(w) ==
  /\ open[w] = "waiting" /\ w \notin over
  /\ over' = over \cup {w}
  /\ IF HandCloses
     THEN /\ open' = [open EXCEPT ![w] = "canceled"]
          /\ ends' = [ends EXCEPT ![w] = @ + 1]
     ELSE UNCHANGED <<open, ends>>
  /\ UNCHANGED <<seen, match, stored, due, cursor, delivery, uses, opens, kills>>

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
  /\ reading \in BOOLEAN
  /\ block \subseteq Waits
  /\ last \in BOOLEAN
  /\ failed \in BOOLEAN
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
  (stored /\ ~due /\ ~reading) =>
    \A w \in Waits : (open[w] = "waiting" /\ w \notin match) => ~MayUse(w)
=============================================================================
