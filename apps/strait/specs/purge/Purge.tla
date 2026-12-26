------------------------------- MODULE Purge -------------------------------
\* One project from soft delete to purge, with the two writers that can meet the
\* purge: a create that revives the project by its slug, and a run insert.
\*
\* "rows" stands for the project's child rows below its jobs (runs, secrets,
\* settings and so on) and "job" for the parent rows an insert needs. A run in
\* the model is unfinished.
\*
\* The project's Record is a count of entries. It outlives the purge until the
\* chain delete removes it, and meets an audit write that arrives late and a
\* legal hold.

EXTENDS Naturals

CONSTANTS
  Rows,             \* child rows the project has before it is deleted
  Recheck,          \* TRUE: every purge batch locks the project row and rechecks it
  Marker,           \* TRUE: the first batch marks the project, and revive refuses a marked one
  ProjectLast,      \* TRUE: the project row is deleted only after its children
  Entries,          \* record entries the project has before it is deleted
  RecordAfter,      \* TRUE: the chain delete refuses a project whose row is still there
  HoldCheck,        \* TRUE: the chain delete refuses a chain under a legal hold
  LogTogether,      \* TRUE: the platform audit entry commits with the delete
  AppMayPurge       \* TRUE: the application role may call the chain delete

VARIABLES
  project,    \* "live", "deleted" or "gone"
  past,       \* TRUE once the revive window has closed
  marked,     \* projects.purge_started_at is set
  rows,       \* child rows left
  job,        \* the job row exists
  runs,       \* committed runs
  lock,       \* holder of the projects row lock: "free", "purge", "revive" or "insert"
  purger,     \* "idle", "listed" or "batch"
  reviver,    \* "idle", "begun", "locked" or "done"
  inWindow,   \* what the reviver's transaction time says about the window
  inserter,   \* "idle", "locked" or "done"
  lost,       \* TRUE once a purge removed a row of a project that a create then returned
  chain,      \* record entries left
  late,       \* TRUE once the late audit write has happened
  hold,       \* "none", "held" or "released"
  logged,     \* the platform audit says the chain was deleted
  unlogged,   \* TRUE between a chain delete and its audit entry, when they are apart
  erased,     \* TRUE once the chain delete removed an entry of a project that had a row
  broken,     \* TRUE once the chain delete removed a held entry
  byApp       \* TRUE once the application role removed an entry

record == <<chain, late, hold, logged, unlogged, erased, broken, byApp>>
vars == <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, record>>

Init ==
  /\ project = "live"
  /\ past = FALSE
  /\ marked = FALSE
  /\ rows = Rows
  /\ job = TRUE
  /\ runs = 0
  /\ lock = "free"
  /\ purger = "idle"
  /\ reviver = "idle"
  /\ inWindow = FALSE
  /\ inserter = "idle"
  /\ lost = FALSE
  /\ chain = Entries
  /\ late = FALSE
  /\ hold = "none"
  /\ logged = FALSE
  /\ unlogged = FALSE
  /\ erased = FALSE
  /\ broken = FALSE
  /\ byApp = FALSE

Incomplete == rows < Rows \/ ~job

\* store.DeleteProject: FOR UPDATE on the project, refused while a run is
\* unfinished, then deleted_at is set. One transaction.
Delete ==
  /\ project = "live"
  /\ ~past
  /\ lock = "free"
  /\ runs = 0
  /\ project' = "deleted"
  /\ UNCHANGED <<past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, record>>

\* Thirty days pass.
Age ==
  /\ project = "deleted"
  /\ ~past
  /\ past' = TRUE
  /\ UNCHANGED <<project, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, record>>

\* store.ProvisionProject begins. now() is the transaction's start time, so a
\* create that began inside the window still sees it open later.
ReviveBegin ==
  /\ reviver = "idle"
  /\ project = "deleted"
  /\ inWindow' = ~past
  /\ reviver' = "begun"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, inserter, lost, record>>

\* store.claimProjectSlug: SELECT ... FOR UPDATE of the tombstone.
ReviveLock ==
  /\ reviver = "begun"
  /\ lock = "free"
  /\ IF project = "deleted" /\ inWindow /\ (Marker => ~marked)
     THEN /\ lock' = "revive"
          /\ reviver' = "locked"
     ELSE /\ lock' = lock
          /\ reviver' = "done"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, purger, inWindow, inserter, lost, record>>

ReviveCommit ==
  /\ reviver = "locked"
  /\ project' = "live"
  /\ lost' = Incomplete
  /\ lock' = "free"
  /\ reviver' = "done"
  /\ UNCHANGED <<past, marked, rows, job, runs, purger, inWindow, inserter, record>>

\* store.ListPurgeableProjects, outside any transaction.
PurgeList ==
  /\ purger = "idle"
  /\ project = "deleted"
  /\ past
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, reviver, inWindow, inserter, lost, record>>

\* store.PurgeProjectBatch begins: lock the project row and recheck it.
PurgeBegin ==
  /\ purger = "listed"
  /\ lock = "free"
  /\ IF Recheck /\ ~(project = "deleted" /\ past)
     THEN /\ purger' = "idle"
          /\ UNCHANGED <<lock, marked>>
     ELSE /\ lock' = "purge"
          /\ marked' = (marked \/ Marker)
          /\ purger' = "batch"
  /\ UNCHANGED <<project, past, rows, job, runs, reviver, inWindow, inserter, lost, record>>

\* One bounded batch, children before parents, committed on its own.
PurgeRows ==
  /\ purger = "batch"
  /\ rows > 0
  /\ rows' = rows - 1
  /\ lock' = "free"
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, job, runs, reviver, inWindow, inserter, lost, record>>

PurgeJob ==
  /\ purger = "batch"
  /\ rows = 0
  /\ job
  /\ ProjectLast \/ project = "gone"
  /\ job' = FALSE
  /\ runs' = 0
  /\ lock' = "free"
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, rows, reviver, inWindow, inserter, lost, record>>

PurgeProject ==
  /\ purger = "batch"
  /\ rows = 0
  /\ project # "gone"
  /\ ProjectLast => ~job
  /\ project' = "gone"
  /\ lock' = "free"
  /\ purger' = IF ProjectLast \/ ~job THEN "idle" ELSE "listed"
  /\ UNCHANGED <<past, marked, rows, job, runs, reviver, inWindow, inserter, lost, record>>

\* The process dies mid batch; the transaction rolls back and the next pass
\* starts from the listing.
PurgeCrash ==
  /\ purger = "batch"
  /\ lock' = "free"
  /\ purger' = "idle"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, reviver, inWindow, inserter, lost, record>>

\* A wrong order leaves the purger working on a project it can no longer list.
PurgeResume ==
  /\ purger = "listed"
  /\ project = "gone"
  /\ job
  /\ lock = "free"
  /\ ~Recheck \/ ~ProjectLast
  /\ lock' = "purge"
  /\ purger' = "batch"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, reviver, inWindow, inserter, lost, record>>

\* store.runProjectLock and the run insert: FOR KEY SHARE on the project row,
\* which a project with no row does not stop; the insert selects from jobs.
InsertLock ==
  /\ inserter = "idle"
  /\ project # "gone" => lock = "free"
  /\ IF project # "deleted" /\ job
     THEN /\ lock' = IF project = "gone" THEN lock ELSE "insert"
          /\ inserter' = "locked"
     ELSE /\ lock' = lock
          /\ inserter' = "done"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, purger, reviver, inWindow, lost, record>>

InsertCommit ==
  /\ inserter = "locked"
  /\ runs' = runs + 1
  /\ lock' = IF lock = "insert" THEN "free" ELSE lock
  /\ inserter' = "done"
  /\ UNCHANGED <<project, past, marked, rows, job, purger, reviver, inWindow, lost, record>>

\* The run reaches a final state.
RunEnds ==
  /\ runs > 0
  /\ runs' = runs - 1
  /\ UNCHANGED <<project, past, marked, rows, job, lock, purger, reviver, inWindow, inserter, lost, record>>

\* store.PurgeRecordBatch, on a connection of the strait_purge role: one
\* transaction that locks the chain's head, calls record_purge_project and, when
\* the chain is gone, appends to the platform chain. ListPurgedRecordChains only
\* offers a chain with no hold.
RecordBatch ==
  /\ chain > 0
  /\ RecordAfter => project = "gone"
  /\ HoldCheck => hold # "held"
  /\ chain' = chain - 1
  /\ erased' = (erased \/ project # "gone")
  /\ broken' = (broken \/ hold = "held")
  /\ logged' = IF chain' = 0 /\ LogTogether THEN TRUE ELSE logged
  /\ unlogged' = IF chain' = 0 /\ ~LogTogether THEN TRUE ELSE unlogged
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, late, hold, byApp>>

\* The audit entry written on its own, for the mutation that splits it off.
RecordLog ==
  /\ unlogged
  /\ logged' = TRUE
  /\ unlogged' = FALSE
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, chain, late, hold, erased, broken, byApp>>

\* The process dies before it writes the separate entry.
RecordCrash ==
  /\ unlogged
  /\ unlogged' = FALSE
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, chain, late, hold, logged, erased, broken, byApp>>

\* An audit write that arrives whenever it likes, such as a dead-letter replay.
LateWrite ==
  /\ ~late
  /\ chain' = chain + 1
  /\ late' = TRUE
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, hold, logged, unlogged, erased, broken, byApp>>

PlaceHold ==
  /\ hold = "none"
  /\ chain > 0
  /\ hold' = "held"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, chain, late, logged, unlogged, erased, broken, byApp>>

ReleaseHold ==
  /\ hold = "held"
  /\ hold' = "released"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, chain, late, logged, unlogged, erased, broken, byApp>>

\* The application role calling record_purge_project on its own, which writes no
\* platform entry. The grant is what stops it.
AppRecordCall ==
  /\ AppMayPurge
  /\ chain > 0
  /\ project = "gone"
  /\ hold # "held"
  /\ chain' = chain - 1
  /\ byApp' = TRUE
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost, late, hold, logged, unlogged, erased, broken>>

Next ==
  \/ Delete \/ Age
  \/ ReviveBegin \/ ReviveLock \/ ReviveCommit
  \/ PurgeList \/ PurgeBegin \/ PurgeRows \/ PurgeJob \/ PurgeProject \/ PurgeCrash \/ PurgeResume
  \/ InsertLock \/ InsertCommit \/ RunEnds
  \/ RecordBatch \/ RecordLog \/ RecordCrash \/ LateWrite \/ PlaceHold \/ ReleaseHold
  \/ AppRecordCall

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ project \in {"live", "deleted", "gone"}
  /\ rows \in 0..Rows
  /\ runs \in 0..1
  /\ lock \in {"free", "purge", "revive", "insert"}
  /\ chain \in 0..(Entries + 1)
  /\ hold \in {"none", "held", "released"}

\* A project that a create brought back has all of its rows.
RevivedProjectIsWhole == ~lost

\* A live project loses nothing to a purge.
LiveProjectKeepsRows == project = "live" => ~Incomplete

\* A purged project leaves no row behind.
NothingLeftBehind == (project = "gone" /\ purger = "idle") => (rows = 0 /\ ~job /\ runs = 0)

\* No unfinished run belongs to a deleted or purged project.
NoRunWithoutAProject == runs > 0 => project = "live"

\* Nothing leaves the Record of a project that is live or still being purged.
RecordWaitsForThePurge == ~erased

\* A legal hold keeps its entries.
HeldRecordIsKept == ~broken

\* Only the strait_purge role removes entries.
OnlyThePurgeRoleRemoves == ~byApp

\* A chain that was deleted whole is in the platform audit.
DeletedRecordIsLogged == (chain = 0 /\ ~unlogged) => (logged \/ Entries = 0)
=============================================================================
