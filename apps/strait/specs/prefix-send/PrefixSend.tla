---------------------------- MODULE PrefixSend ----------------------------
\* A series of sends by prefix over keys that have an open wait, each send bounded to Limit keys,
\* while waits close at any time and answers get lost.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Keys,      \* the keys with the prefix, as 1..N, in key order
  Limit,     \* the most keys one send reaches (eventPrefixKeyLimit)
  Honest,    \* TRUE: the answer says more when it found more than Limit keys; FALSE: it never says more
  Cursor,    \* TRUE: a send starts after the last key of the one before; FALSE: every send starts at the first key
  Losses,    \* the most answers that get lost, each of which makes the sender repeat its send
  Dedupe     \* "page": a repeat finds the record of its own page; "series": the record of any page of the series;
             \* "none": no record is kept

VARIABLES
  open,      \* the keys that still have an open wait
  got,       \* got[k]: events the series stored for key k
  after,     \* the cursor the next send uses, 0 for none
  more,      \* the last answer said keys are left
  sends,     \* sends the caller has an answer to
  lost,      \* answers lost so far
  record     \* record[c]: the answer saved with the events of the page after cursor c, or None

vars == <<open, got, after, more, sends, lost, record>>

None == [more |-> FALSE, after |-> 0, saved |-> FALSE]

\* The record a send with cursor c finds.
Saved(c) ==
  CASE Dedupe = "page"   -> record[c]
    [] Dedupe = "series" -> IF \E d \in DOMAIN record : record[d].saved
                            THEN record[CHOOSE d \in DOMAIN record : record[d].saved] ELSE None
    [] OTHER             -> None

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
  /\ lost = 0
  /\ record = [c \in 0..Cardinality(Keys) |-> None]

\* triggers.Service.Send of a prefix: in one transaction it looks for the record of its page, stores the events of
\* the first Limit keys it found, and saves the answer. A repeat that finds the record gets that answer and stores
\* nothing. The answer reaches the sender or is lost after the commit; then the sender sends the same again.
Send(answered) ==
  /\ more
  /\ sends < MaxSends
  /\ answered \/ lost < Losses
  /\ LET saved == Saved(after)
         found == Found(after)
         reached == Take(found, Limit)
         answer == IF saved.saved THEN saved
                   ELSE [saved |-> TRUE,
                         more |-> Honest /\ (Cardinality(found) > Limit),
                         after |-> IF Cursor /\ reached # {} THEN CHOOSE k \in reached : \A j \in reached : j <= k
                                   ELSE IF Cursor THEN after ELSE 0]
     IN /\ got' = [k \in Keys |-> IF ~saved.saved /\ k \in reached THEN got[k] + 1 ELSE got[k]]
        /\ record' = [record EXCEPT ![after] = IF saved.saved THEN @ ELSE answer]
        /\ IF answered
             THEN /\ more' = answer.more
                  /\ after' = answer.after
                  /\ sends' = sends + 1
                  /\ UNCHANGED lost
             ELSE /\ lost' = lost + 1
                  /\ UNCHANGED <<more, after, sends>>
  /\ UNCHANGED open

\* An open wait ends: its run is woken by another event, times out or is canceled.
Close(k) ==
  /\ k \in open
  /\ open' = open \ {k}
  /\ UNCHANGED <<got, after, more, sends, lost, record>>

Next == \E answered \in BOOLEAN : Send(answered) \/ \E k \in Keys : Close(k)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ open \subseteq Keys
  /\ got \in [Keys -> Nat]
  /\ after \in 0..Cardinality(Keys)
  /\ more \in BOOLEAN
  /\ sends \in 0..MaxSends
  /\ lost \in 0..Losses
  /\ record \in [0..Cardinality(Keys) -> [saved : BOOLEAN, more : BOOLEAN, after : 0..Cardinality(Keys)]]

\* No key gets the same send twice, so no wait is woken twice by one series.
Once == \A k \in Keys : got[k] <= 1

\* When the answer says no keys are left, every key whose wait stayed open the whole series got its
\* event. A key whose wait closed may or may not have it.
NothingMissed ==
  ~more => \A k \in open : got[k] = 1

\* The series ends in the bound: a caller that follows the answers stops.
Ends == (sends = MaxSends) => ~more
=============================================================================
