----------------------------- MODULE ChildLimit -----------------------------
(* The limit on how many runs one run starts. Each spawn or continuation of the *)
(* same parent locks the parent's counter row, reads the total from it, and     *)
(* creates its child only when the total is below the limit. The statement that *)
(* inserts the child adds to the total, and the lock lasts until the commit.    *)
EXTENDS Naturals

CONSTANTS
  Spawners,            \* requests that start a child of one parent
  Max,                 \* max_child_runs
  LockedRead,          \* the total is read by the statement that locks the row
  AddWithInsert,       \* the insert of the child adds to the total
  CountExisting        \* the limit counts the child rows that exist instead

VARIABLES
  total,               \* run_child_waits.started_children
  rows,                \* child runs that exist
  started,             \* child runs ever committed
  holder,              \* the request that holds the counter row, or NoOne
  pc,
  seen                 \* the count a request compares with the limit

vars == <<total, rows, started, holder, pc, seen>>

NoOne == "none"

Count == IF CountExisting THEN rows ELSE total

Init ==
  /\ total = 0
  /\ rows = 0
  /\ started = 0
  /\ holder = NoOne
  /\ pc = [s \in Spawners |-> "start"]
  /\ seen = [s \in Spawners |-> 0]

(* store.CountChildRunsForUpdate: INSERT ... ON CONFLICT DO UPDATE ...         *)
(* RETURNING. A conflicting upsert returns the version of the row it locks.    *)
Lock(s) ==
  /\ pc[s] = IF LockedRead THEN "start" ELSE "read"
  /\ holder = NoOne
  /\ holder' = s
  /\ seen' = IF LockedRead THEN [seen EXCEPT ![s] = Count] ELSE seen
  /\ pc' = [pc EXCEPT ![s] = "locked"]
  /\ UNCHANGED <<total, rows, started>>

(* The unlocked variant: the count is read before the lock is held.            *)
ReadEarly(s) ==
  /\ ~LockedRead
  /\ pc[s] = "start"
  /\ seen' = [seen EXCEPT ![s] = Count]
  /\ pc' = [pc EXCEPT ![s] = "read"]
  /\ UNCHANGED <<total, rows, started, holder>>

(* createChildRun refuses with child_limit and rolls back.                     *)
Refuse(s) ==
  /\ pc[s] = "locked"
  /\ seen[s] >= Max
  /\ holder' = NoOne
  /\ pc' = [pc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<total, rows, started, seen>>

(* The run insert and run_child_started commit together.                       *)
Commit(s) ==
  /\ pc[s] = "locked"
  /\ seen[s] < Max
  /\ rows' = rows + 1
  /\ started' = started + 1
  /\ total' = IF AddWithInsert THEN total + 1 ELSE total
  /\ holder' = NoOne
  /\ pc' = [pc EXCEPT ![s] = IF AddWithInsert THEN "done" ELSE "adding"]
  /\ UNCHANGED seen

(* The variant that adds to the total in a later statement.                    *)
Add(s) ==
  /\ pc[s] = "adding"
  /\ total' = total + 1
  /\ pc' = [pc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<rows, started, holder, seen>>

(* A refused job, an admission error or a crash rolls the transaction back.    *)
Rollback(s) ==
  /\ pc[s] = "locked"
  /\ holder' = NoOne
  /\ pc' = [pc EXCEPT ![s] = "done"]
  /\ UNCHANGED <<total, rows, started, seen>>

(* Retention deletes a child run that ended long ago.                          *)
Retention ==
  /\ rows > 0
  /\ rows' = rows - 1
  /\ UNCHANGED <<total, started, holder, pc, seen>>

Next ==
  \/ \E s \in Spawners :
       Lock(s) \/ ReadEarly(s) \/ Refuse(s) \/ Commit(s) \/ Add(s) \/ Rollback(s)
  \/ Retention

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ total \in 0..3
  /\ rows \in 0..3
  /\ started \in 0..3
  /\ holder \in Spawners \cup {NoOne}

(* A run never starts more than Max runs.                                     *)
WithinLimit == started <= Max
=============================================================================
