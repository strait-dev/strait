------------------------- MODULE WorkflowWaitLocks -------------------------
\* The locks of the transactions around the waits of two workflow runs: saves, opens of waits, the
\* insert of an event, the wakes it causes, timers, the end of a call and a cancel. Design model of P5,
\* written before the code. Each transaction takes its locks one at a time and frees them when it ends.
EXTENDS Integers, Sequences

CONSTANT Plan   \* transaction -> its locks in order, each <<name, mode>>; mode "S" or "X"

Txs == DOMAIN Plan

VARIABLES at,   \* transaction -> how many locks it holds
          asked,  \* transaction -> TRUE: it waits for its next lock, in the queue of that lock
          ended   \* transaction -> it committed
vars == <<at, asked, ended>>

Init == at = [t \in Txs |-> 0] /\ asked = [t \in Txs |-> FALSE] /\ ended = [t \in Txs |-> FALSE]

Conflict(a, b) == a[1] = b[1] /\ (a[2] = "X" \/ b[2] = "X")
Wants(t) == Plan[t][at[t] + 1]
Holds(t) == IF ended[t] THEN {} ELSE {Plan[t][i] : i \in 1..at[t]}
\* u holds what t asks for, or stands in the queue of that lock with a mode that t must wait behind.
BlockedBy(t, u) ==
  /\ t # u /\ asked[t]
  /\ \/ \E l \in Holds(u) : Conflict(l, Wants(t))
     \/ asked[u] /\ ~ended[u] /\ Wants(u)[2] = "X" /\ Wants(t)[2] = "S" /\ Wants(u)[1] = Wants(t)[1]

Ask(t) ==
  /\ ~ended[t] /\ ~asked[t] /\ at[t] < Len(Plan[t])
  /\ asked' = [asked EXCEPT ![t] = TRUE] /\ UNCHANGED <<at, ended>>
Get(t) ==
  /\ asked[t] /\ \A u \in Txs : \A l \in Holds(u) : u = t \/ ~Conflict(l, Wants(t))
  /\ asked' = [asked EXCEPT ![t] = FALSE] /\ at' = [at EXCEPT ![t] = @ + 1] /\ UNCHANGED ended
\* Commit, or the rollback of a process that died.
End(t) ==
  /\ ~ended[t] /\ ~asked[t]
  /\ at[t] = Len(Plan[t]) \/ at[t] > 0
  /\ ended' = [ended EXCEPT ![t] = TRUE] /\ UNCHANGED <<at, asked>>

Next == \E t \in Txs : Ask(t) \/ Get(t) \/ End(t)
Spec == Init /\ [][Next]_vars /\ \A t \in Txs : WF_vars(Ask(t)) /\ WF_vars(Get(t)) /\ WF_vars(End(t))

TypeOK == at \in [Txs -> 0..6] /\ asked \in [Txs -> BOOLEAN] /\ ended \in [Txs -> BOOLEAN]
\* No set of transactions waits in a circle.
NoDeadlock ==
  ~\E S \in SUBSET Txs : S # {} /\ \A t \in S : asked[t] /\ \E u \in S : BlockedBy(t, u)
\* Every transaction ends.
AllEnd == <>(\A t \in Txs : ended[t])

S(l) == <<l, "S">>
X(l) == <<l, "X">>
\* The order of the rules: event keys, runs by id, attempts by run, waits, journal.
Fixed == [
  saves  |-> <<X("attempt1"), X("attempt2")>>,          \* a group of plain saves of both runs
  open1  |-> <<S("key"), X("run1"), X("attempt1")>>,
  open2  |-> <<S("key"), X("run2"), X("attempt2")>>,
  event  |-> <<X("key")>>,
  match  |-> <<X("run1"), X("run2"), X("wait1")>>,      \* the block of runs an event wakes, or due timers
  cancel |-> <<X("run1"), X("attempt1"), X("wait1")>>]  \* the same as the end of a call
\* An event with few waits may wake them in the transaction that stores it.
FixedOne == [Fixed EXCEPT !.event = <<X("key"), X("run1"), X("run2"), X("wait1")>>]
\* design.md: a save takes only the attempt and the journal, and the open of a wait is a save.
AsDesigned == [FixedOne EXCEPT
  !.open1 = <<X("attempt1"), S("key")>>, !.open2 = <<X("attempt2"), S("key")>>]
\* A block of runs in the order the waits were found.
Unsorted == [Fixed EXCEPT !.match = <<X("run2"), X("run1"), X("wait1")>>,
                          !.event = <<X("key"), X("run1"), X("run2")>>]
\* One message opens two waits, and takes the keys in the order of the message.
TwoKeys == [Fixed EXCEPT !.open1 = <<S("keyB"), S("key"), X("run1"), X("attempt1")>>,
                         !.open2 = <<S("key"), S("keyB"), X("run2"), X("attempt2")>>,
                         !.saves = <<X("key")>>, !.event = <<X("keyB")>>]
=============================================================================
