--------------------------- MODULE WorkflowSelect ---------------------------
\* step.select and step.race: branches end in any order while calls crash and replay. Design model of
\* P5, written before the code. Each branch holds one step with the same name, "x".
EXTENDS Integers, FiniteSets

CONSTANTS
  Branches,
  MaxCalls,     \* bound: calls of the run
  SaveWinner,   \* the winner is a saved step of its own; FALSE: each call takes it from the results it sees
  PathKeys      \* a step's key holds its branch; FALSE: name and counter, in the order the branches ended

VARIABLES
  done,      \* branches whose result is saved
  rows,      \* key -> the branch whose result the row holds, or 0
  winner,    \* the saved winner, or 0
  calls,     \* calls made so far
  live,      \* a call is running
  seen,      \* branches whose results this call read
  chose,     \* the winners that customer code ever saw
  order,     \* how many branch steps this call met
  wrong      \* a branch was given the result of another one

vars == <<done, rows, winner, calls, live, seen, chose, order, wrong>>
Keys == Branches

Init ==
  /\ done = {} /\ rows = [k \in Keys |-> 0] /\ winner = 0 /\ calls = 0 /\ live = FALSE
  /\ seen = {} /\ chose = {} /\ order = 0 /\ wrong = FALSE

Call ==
  /\ ~live /\ calls < MaxCalls
  /\ calls' = calls + 1 /\ live' = TRUE /\ seen' = {} /\ order' = 0
  /\ UNCHANGED <<done, rows, winner, chose, wrong>>

\* A branch reaches its step in this call. With a row under its key it takes that result, else it runs.
Branch(b) ==
  /\ live /\ b \notin seen
  /\ LET key == IF PathKeys THEN b ELSE order + 1 IN
       /\ rows' = [rows EXCEPT ![key] = IF @ = 0 THEN b ELSE @]
       /\ wrong' = (wrong \/ (rows[key] # 0 /\ rows[key] # b))
  /\ done' = done \cup {b} /\ seen' = seen \cup {b} /\ order' = order + 1
  /\ UNCHANGED <<winner, calls, live, chose>>

\* The select returns. The first save of the winner stays, and a later call reads it.
Choose(b) ==
  /\ live /\ b \in seen
  /\ IF SaveWinner
       THEN winner' = (IF winner = 0 THEN b ELSE winner) /\ chose' = chose \cup {winner'}
       ELSE winner' = winner /\ chose' = chose \cup {b}
  /\ live' = FALSE      \* the call goes on past the select and then ends or dies
  /\ UNCHANGED <<done, rows, calls, seen, order, wrong>>

Crash == live /\ live' = FALSE /\ UNCHANGED <<done, rows, winner, calls, seen, chose, order, wrong>>

Next == Call \/ Crash \/ \E b \in Branches : Branch(b) \/ Choose(b)
Spec == Init /\ [][Next]_vars

TypeOK == winner \in Branches \cup {0} /\ calls \in 0..MaxCalls /\ rows \in [Keys -> Branches \cup {0}]
\* Customer code never sees two winners for one select.
OneWinner == Cardinality(chose) <= 1
\* A branch never gets the saved result of another branch.
OwnResult == ~wrong
\* The winner is a branch that ended.
WinnerEnded == winner # 0 => winner \in done
=============================================================================
