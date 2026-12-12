--------------------------- MODULE SubscriptionCap ---------------------------
(* The cap on subscriptions of one event source. Each create takes the        *)
(* project's lock for the limit, counts the subscriptions of the source,     *)
(* inserts only below the cap and holds the lock until its transaction ends. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Creators,            \* requests that subscribe to event sources of one project
  Sources,             \* event sources of that project
  Cap,                 \* subscriptions_per_source
  Locked,              \* the count is read under the lock
  HeldToCommit         \* the lock lasts until the insert is committed

VARIABLES
  committed,           \* committed subscriptions of each source
  holder,              \* the request that holds the project's lock, or NoOne
  pc,
  source,              \* the source each request subscribes to
  seen                 \* the count a request compares with the cap

vars == <<committed, holder, pc, source, seen>>

NoOne == "none"

Init ==
  /\ committed = [s \in Sources |-> 0]
  /\ holder = NoOne
  /\ pc = [c \in Creators |-> "start"]
  /\ source \in [Creators -> Sources]
  /\ seen = [c \in Creators |-> 0]

(* usage.Service.AdmitResource: pg_advisory_xact_lock.                       *)
Lock(c) ==
  /\ pc[c] = "start"
  /\ Locked => holder = NoOne
  /\ holder' = IF Locked THEN c ELSE holder
  /\ pc' = [pc EXCEPT ![c] = "locked"]
  /\ UNCHANGED <<committed, source, seen>>

(* The count is a later statement, which sees what is committed by then.     *)
Count(c) ==
  /\ pc[c] = "locked"
  /\ seen' = [seen EXCEPT ![c] = committed[source[c]]]
  /\ pc' = [pc EXCEPT ![c] = "counted"]
  /\ UNCHANGED <<committed, holder, source>>

(* 409: the request transaction rolls back and the lock goes.                *)
Refuse(c) ==
  /\ pc[c] = "counted"
  /\ seen[c] >= Cap
  /\ holder' = IF holder = c THEN NoOne ELSE holder
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<committed, source, seen>>

(* The broken variant that frees the lock before the commit, as a check     *)
(* outside the insert's transaction would.                                   *)
ReleaseEarly(c) ==
  /\ ~HeldToCommit
  /\ pc[c] = "counted"
  /\ seen[c] < Cap
  /\ holder' = IF holder = c THEN NoOne ELSE holder
  /\ pc' = [pc EXCEPT ![c] = "released"]
  /\ UNCHANGED <<committed, source, seen>>

(* The insert and the release of the lock commit together.                   *)
Commit(c) ==
  /\ pc[c] = IF HeldToCommit THEN "counted" ELSE "released"
  /\ seen[c] < Cap
  /\ committed' = [committed EXCEPT ![source[c]] = @ + 1]
  /\ holder' = IF holder = c THEN NoOne ELSE holder
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<source, seen>>

(* Any other failure, or a crash, before the commit.                         *)
Abort(c) ==
  /\ pc[c] \in {"locked", "counted", "released"}
  /\ holder' = IF holder = c THEN NoOne ELSE holder
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<committed, source, seen>>

Done ==
  /\ \A c \in Creators : pc[c] = "done"
  /\ UNCHANGED vars

Next ==
  \/ \E c \in Creators :
       Lock(c) \/ Count(c) \/ Refuse(c) \/ ReleaseEarly(c) \/ Commit(c) \/ Abort(c)
  \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ committed \in [Sources -> 0..Cardinality(Creators)]
  /\ holder \in Creators \cup {NoOne}
  /\ seen \in [Creators -> 0..Cardinality(Creators)]

\* No source ever holds more subscriptions than the cap.
NeverOverCap == \A s \in Sources : committed[s] <= Cap

=============================================================================
