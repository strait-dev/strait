------------------------------ MODULE RowClaim ------------------------------
\* Several nodes lease rows of one table, none of them skipping a locked row. A
\* node reads the rows that look free, locks them one at a time in key order,
\* checks each is still free once it holds them all, and writes its lease on the
\* rows that are. The webhook deliveries, the notification deliveries and the
\* aged dead letter rows are claimed this way.
EXTENDS Integers, FiniteSets

CONSTANTS
  Rows,      \* the rows of the table, ordered by key
  Nodes,
  Recheck,   \* FALSE: the lease is written on every row picked
  Ordered,   \* FALSE: a node locks its rows in any order
  Faults     \* nodes that die holding rows

None == "none"

VARIABLES
  lease,   \* the node that holds each row's lease
  lock,    \* the node that holds each row's lock
  pc,      \* where each node is: idle, locking
  pick,    \* the rows a node read as free
  held,    \* the rows a node has locked
  got,     \* the rows a node leased and has not sent
  done,    \* rows sent and settled
  over,    \* a lease was written on a row another node still held
  faults

vars == <<lease, lock, pc, pick, held, got, done, over, faults>>

Min(S) == CHOOSE x \in S : \A y \in S : x <= y

Free == {r \in Rows : lease[r] = None /\ r \notin done}

Init ==
  /\ lease = [r \in Rows |-> None]
  /\ lock = [r \in Rows |-> None]
  /\ pc = [n \in Nodes |-> "idle"]
  /\ pick = [n \in Nodes |-> {}]
  /\ held = [n \in Nodes |-> {}]
  /\ got = [n \in Nodes |-> {}]
  /\ done = {}
  /\ over = FALSE
  /\ faults = 0

\* A node reads without a lock. What it reads may be leased before it writes.
Pick(n) ==
  /\ pc[n] = "idle"
  /\ Free # {}
  /\ pick' = [pick EXCEPT ![n] = Free]
  /\ pc' = [pc EXCEPT ![n] = "locking"]
  /\ UNCHANGED <<lease, lock, held, got, done, over, faults>>

\* A lock waits while another node holds the row.
Lock(n) ==
  /\ pc[n] = "locking"
  /\ \E r \in pick[n] \ held[n] :
       /\ lock[r] = None
       /\ (Ordered => r = Min(pick[n] \ held[n]))
       /\ lock' = [lock EXCEPT ![r] = n]
       /\ held' = [held EXCEPT ![n] = held[n] \cup {r}]
  /\ UNCHANGED <<lease, pc, pick, got, done, over, faults>>

\* With every lock held the node checks each row again and writes its lease.
Write(n) ==
  /\ pc[n] = "locking"
  /\ pick[n] # {}
  /\ pick[n] \subseteq held[n]
  /\ LET take == IF Recheck THEN {r \in held[n] : lease[r] = None /\ r \notin done} ELSE held[n]
     IN /\ lease' = [r \in Rows |-> IF r \in take THEN n ELSE lease[r]]
        /\ got' = [got EXCEPT ![n] = got[n] \cup take]
        /\ over' = (over \/ \E r \in take : lease[r] # None)
  /\ lock' = [r \in Rows |-> IF r \in held[n] THEN None ELSE lock[r]]
  /\ held' = [held EXCEPT ![n] = {}]
  /\ pick' = [pick EXCEPT ![n] = {}]
  /\ pc' = [pc EXCEPT ![n] = "idle"]
  /\ UNCHANGED <<done, faults>>

\* The node sends a row it leased and writes the outcome under its lease.
Send(n) ==
  /\ \E r \in got[n] :
       /\ got' = [got EXCEPT ![n] = got[n] \ {r}]
       /\ done' = done \cup {r}
       /\ lease' = [lease EXCEPT ![r] = None]
  /\ UNCHANGED <<lock, pc, pick, held, over, faults>>

\* A node dies. Its locks go with its transaction; its leases stay until they expire.
Crash(n) ==
  /\ faults < Faults
  /\ faults' = faults + 1
  /\ got' = [got EXCEPT ![n] = {}]
  /\ lock' = [r \in Rows |-> IF r \in held[n] THEN None ELSE lock[r]]
  /\ held' = [held EXCEPT ![n] = {}]
  /\ pick' = [pick EXCEPT ![n] = {}]
  /\ pc' = [pc EXCEPT ![n] = "idle"]
  /\ UNCHANGED <<lease, done, over>>

\* A lease nobody can send under passes its time.
Expire(r) ==
  /\ lease[r] # None
  /\ r \notin got[lease[r]]
  /\ lease' = [lease EXCEPT ![r] = None]
  /\ UNCHANGED <<lock, pc, pick, held, got, done, over, faults>>

Finished ==
  /\ done = Rows
  /\ UNCHANGED vars

Next ==
  \/ \E n \in Nodes : Pick(n) \/ Lock(n) \/ Write(n) \/ Send(n) \/ Crash(n)
  \/ \E r \in Rows : Expire(r)
  \/ Finished

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ \A n \in Nodes : WF_vars(Pick(n)) /\ WF_vars(Lock(n)) /\ WF_vars(Write(n)) /\ WF_vars(Send(n))
  /\ \A r \in Rows : WF_vars(Expire(r))

TypeOK ==
  /\ lease \in [Rows -> Nodes \cup {None}]
  /\ lock \in [Rows -> Nodes \cup {None}]
  /\ pc \in [Nodes -> {"idle", "locking"}]
  /\ done \subseteq Rows

\* No row has two holders: a lease is never written over a live one.
NoDoubleLease == ~over

\* A row is sent only by the node whose lease is current.
SendersHoldTheLease == \A n \in Nodes : \A r \in got[n] : lease[r] = n

\* Every row is sent in the end, whatever a crashed node held.
EveryRowIsSent == <>(done = Rows)
=============================================================================
