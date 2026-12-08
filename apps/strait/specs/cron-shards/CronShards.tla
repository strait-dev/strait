------------------------------ MODULE CronShards ------------------------------
(***************************************************************************)
(* The schedule leader fires with several workers at once. Each takes a   *)
(* batch of due schedules, locks the admission locks of the batch's       *)
(* projects, counts and inserts runs against the project quota, and       *)
(* commits. Workers own the projects of one shard, so two workers never   *)
(* want the same project's lock.                                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Quota,        \* queued runs a project may hold
    Sharded,      \* a worker takes only the schedules of its own shard
    LockInOrder   \* locks are taken in the order of the project numbers

Workers   == {1, 2}
Projects  == {1, 2}
Schedules == {1, 2, 3, 4}
\* Schedules 1 and 3 are in project 1, schedules 2 and 4 in project 2.
ProjOf    == [s \in Schedules |-> IF s \in {2, 4} THEN 2 ELSE 1]
\* TakeDueScheduleShard: the shard of a project is a function of its id.
ShardOf   == [p \in Projects |-> p]
None      == 0

VARIABLES
    due,      \* schedules whose time was not decided yet
    rowLock,  \* the worker that holds a schedule row (FOR UPDATE)
    owner,    \* the worker that holds a project's admission lock
    runs,     \* runs counted against each project's quota
    fired,    \* schedules that got a run
    batch,    \* the schedules a worker took
    held,     \* the projects whose admission lock a worker holds
    pc

vars == <<due, rowLock, owner, runs, fired, batch, held, pc>>

Init ==
    /\ due = Schedules
    /\ rowLock = [s \in Schedules |-> None]
    /\ owner = [p \in Projects |-> None]
    /\ runs = [p \in Projects |-> 0]
    /\ fired = {}
    /\ batch = [w \in Workers |-> {}]
    /\ held = [w \in Workers |-> {}]
    /\ pc = [w \in Workers |-> "idle"]

Eligible(w) ==
    {s \in due : rowLock[s] = None /\ (~Sharded \/ ShardOf[ProjOf[s]] = w)}

\* store.TakeDueScheduleShard (or TakeDueSchedules): the due rows of the worker,
\* locked for the transaction.
Take(w) ==
    /\ pc[w] = "idle"
    /\ \E b \in SUBSET Eligible(w) :
        /\ b # {}
        /\ batch' = [batch EXCEPT ![w] = b]
        /\ rowLock' = [s \in Schedules |-> IF s \in b THEN w ELSE rowLock[s]]
    /\ pc' = [pc EXCEPT ![w] = "locking"]
    /\ UNCHANGED <<due, owner, runs, fired, held>>

Needed(w) == {ProjOf[s] : s \in batch[w]} \ held[w]

\* The next project the worker may ask for: the lowest number left when locks are
\* taken in order (store.LockProjectsAdmission), any of them otherwise.
Next(w) ==
    IF LockInOrder
    THEN {CHOOSE p \in Needed(w) : \A q \in Needed(w) : p <= q}
    ELSE Needed(w)

\* store.LockProjectsAdmission: pg_advisory_xact_lock for a project, one at a time.
Lock(w) ==
    /\ pc[w] = "locking" /\ Needed(w) # {}
    /\ \E p \in Next(w) :
        /\ owner[p] = None
        /\ owner' = [owner EXCEPT ![p] = w]
        /\ held' = [held EXCEPT ![w] = @ \cup {p}]
    /\ UNCHANGED <<due, rowLock, runs, fired, batch, pc>>

\* Every lock is held: the worker counts and inserts under them.
Fire(w) ==
    /\ pc[w] = "locking" /\ Needed(w) = {}
    /\ LET ins == {s \in batch[w] : runs[ProjOf[s]] + Cardinality({t \in batch[w] : t < s /\ ProjOf[t] = ProjOf[s]}) < Quota}
       IN /\ runs' = [p \in Projects |-> runs[p] + Cardinality({s \in ins : ProjOf[s] = p})]
          /\ fired' = fired \cup ins
    /\ pc' = [pc EXCEPT ![w] = "committing"]
    /\ UNCHANGED <<due, rowLock, owner, batch, held>>

\* The transaction commits: the schedules move on and the locks are released.
Commit(w) ==
    /\ pc[w] = "committing"
    /\ due' = due \ batch[w]
    /\ rowLock' = [s \in Schedules |-> IF s \in batch[w] THEN None ELSE rowLock[s]]
    /\ owner' = [p \in Projects |-> IF owner[p] = w THEN None ELSE owner[p]]
    /\ batch' = [batch EXCEPT ![w] = {}]
    /\ held' = [held EXCEPT ![w] = {}]
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<runs, fired>>

Finished == /\ due = {} /\ UNCHANGED vars

Step == \E w \in Workers : Take(w) \/ Lock(w) \/ Fire(w) \/ Commit(w)

Spec == Init /\ [][Step \/ Finished]_vars

TypeOK ==
    /\ pc \in [Workers -> {"idle", "locking", "committing"}]
    /\ \A p \in Projects : runs[p] \in 0..Cardinality(Schedules)

\* A project never holds more queued runs than its quota.
NeverOverQuota == \A p \in Projects : runs[p] <= Quota

\* A schedule time is fired at most once.
FiredOnce == \A s \in fired : \A w \in Workers : s \in batch[w] => rowLock[s] = w

\* The point of the shards: a worker never waits for a lock another worker holds.
NoWorkerWaits ==
    \A w \in Workers : pc[w] = "locking" =>
        \A p \in Needed(w) : owner[p] \in {None, w}
===============================================================================
