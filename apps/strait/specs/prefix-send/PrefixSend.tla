---------------------------- MODULE PrefixSend ----------------------------
\* A series of sends by prefix over keys that have an open wait, each send bounded to Limit keys,
\* while waits close at any time.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Keys,      \* the keys with the prefix, as 1..N, in key order
  Limit,     \* the most keys one send reaches (eventPrefixKeyLimit)
  Honest,    \* TRUE: the answer says more when it found more than Limit keys; FALSE: it never says more
  Cursor     \* TRUE: a send starts after the last key of the one before; FALSE: every send starts at the first key

VARIABLES
  open,      \* the keys that still have an open wait
  got,       \* got[k]: events the series stored for key k
  after,     \* the cursor the next send uses, 0 for none
  more,      \* the last answer said keys are left
  sends      \* sends made

vars == <<open, got, after, more, sends>>

\* Enough sends to page through every key once, plus one that finds nothing.
MaxSends == Cardinality(Keys) + 1

\* The keys a send sees: open now and after the cursor, in key order, at most Limit + 1 of them.
Found(c) == {k \in open : k > c}

\* The first n keys of s in key order.
RECURSIVE Take(_, _)
Take(s, n) == IF n = 0 \/ s = {} THEN {}
              ELSE LET m == CHOOSE k \in s : \A j \in s : k <= j
                   IN {m} \cup Take(s \ {m}, n - 1)

Init ==
  /\ open = Keys
  /\ got = [k \in Keys |-> 0]
  /\ after = 0
  /\ more = TRUE
  /\ sends = 0

\* store.SendPrefixEvents: one statement stores the events of the first Limit keys it found and
\* answers whether it found more than Limit.
Send ==
  /\ more
  /\ sends < MaxSends
  /\ LET found == Found(after)
         reached == Take(found, Limit)
     IN /\ got' = [k \in Keys |-> IF k \in reached THEN got[k] + 1 ELSE got[k]]
        /\ more' = Honest /\ (Cardinality(found) > Limit)
        /\ after' = IF Cursor /\ reached # {} THEN CHOOSE k \in reached : \A j \in reached : j <= k
                    ELSE IF Cursor THEN after ELSE 0
  /\ sends' = sends + 1
  /\ UNCHANGED open

\* An open wait ends: its run is woken by another event, times out or is canceled.
Close(k) ==
  /\ k \in open
  /\ open' = open \ {k}
  /\ UNCHANGED <<got, after, more, sends>>

Next == Send \/ \E k \in Keys : Close(k)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ open \subseteq Keys
  /\ got \in [Keys -> Nat]
  /\ after \in 0..Cardinality(Keys)
  /\ more \in BOOLEAN
  /\ sends \in 0..MaxSends

\* No key gets the same send twice, so no wait is woken twice by one series.
Once == \A k \in Keys : got[k] <= 1

\* When the answer says no keys are left, every key whose wait stayed open the whole series got its
\* event. A key whose wait closed may or may not have it.
NothingMissed ==
  ~more => \A k \in open : got[k] = 1

\* The series ends in the bound: a caller that follows the answers stops.
Ends == (sends = MaxSends) => ~more
=============================================================================
