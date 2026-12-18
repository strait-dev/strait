---------------------------- MODULE ParkedKeys -----------------------------
\* The choice a release of parked runs makes for a job with a limit of its own and
\* one for each concurrency key (queue_release_parked). Runs park in the order of
\* the job. A release looks at the first View of them and at the next runs of the
\* keys just freed. When that view was cut short and does not fill the room, it
\* looks at every key that waits (PerKeyLook).
\*
\* Only the choice is modelled: a released run runs at once, and one release is one
\* step, as the park lock of the job makes it. The events, the claim and the
\* reconciler are the subject of specs/returnbatch.

EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
  Keys,
  Max,         \* runs of the job that may run together
  PerKey,      \* runs of one key that may run together
  View,        \* how many parked runs the first look reads
  MaxRuns,     \* runs that may ever park
  PerKeyLook   \* TRUE: the look over every waiting key

VARIABLES
  parked,   \* the keys of the parked runs, oldest first
  running,  \* the number of running runs of each key
  made,     \* runs parked so far
  checked   \* the state is one that a release left

vars == <<parked, running, made, checked>>

RECURSIVE Sum(_, _)
Sum(f, S) == IF S = {} THEN 0 ELSE LET k == CHOOSE x \in S : TRUE IN f[k] + Sum(f, S \ {k})

Min(a, b) == IF a < b THEN a ELSE b
Places(p) == 1..Len(p)

\* Its rank among the parked runs of its key.
Rank(p, i) == Cardinality({j \in 1..i : p[j] = p[i]})
Fits(p, r, i) == Rank(p, i) + r[p[i]] <= PerKey

\* The places a release of the freed keys chooses, given room.
Chosen(p, r, freed, room) ==
  LET front == {i \in Places(p) : i <= View}
      named == {i \in Places(p) : p[i] \in freed /\ Rank(p, i) <= PerKey}
      short == Len(p) >= View /\ Cardinality({i \in front : Fits(p, r, i)}) < room
      look == IF PerKeyLook /\ short THEN Places(p) ELSE front \cup named
      fit == {i \in look : Fits(p, r, i)}
  IN {i \in fit : Cardinality({j \in fit : j < i}) < room}

Release(p, r, freed) ==
  LET chosen == Chosen(p, r, freed, Max - Sum(r, Keys))
      rest == {i \in Places(p) : i \notin chosen}
      nth(n) == CHOOSE i \in rest : Cardinality({j \in rest : j <= i}) = n
  IN /\ parked' = [n \in 1..Cardinality(rest) |-> p[nth(n)]]
     /\ running' = [k \in Keys |-> r[k] + Cardinality({i \in chosen : p[i] = k})]
     /\ checked' = TRUE

Init ==
  /\ parked = <<>>
  /\ running = [k \in Keys |-> 0]
  /\ made = 0
  /\ checked = FALSE

\* A run arrives. It parks, also when it could run: the next release then takes it.
Park(k) ==
  /\ made < MaxRuns
  /\ parked' = Append(parked, k)
  /\ made' = made + 1
  /\ checked' = FALSE
  /\ UNCHANGED running

\* The end of a run releases in its own transaction, with its key named.
Finish(k) ==
  /\ running[k] > 0
  /\ Release(parked, [running EXCEPT ![k] = @ - 1], {k})
  /\ UNCHANGED made

\* The sweep, and a job update: no key is named.
Sweep ==
  /\ Len(parked) > 0
  /\ Release(parked, running, {})
  /\ UNCHANGED made

Next == Sweep \/ \E k \in Keys : Park(k) \/ Finish(k)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ parked \in Seq(Keys) /\ Len(parked) <= MaxRuns
  /\ running \in [Keys -> 0..Max]
  /\ made \in 0..MaxRuns
  /\ checked \in BOOLEAN

LimitsHold == Sum(running, Keys) <= Max /\ \A k \in Keys : running[k] <= PerKey

\* After a release no place of the job stays free while a run waits whose key has room.
NoFreePlaceWasted ==
  checked => (Sum(running, Keys) < Max => \A i \in Places(parked) : running[parked[i]] >= PerKey)
=============================================================================
