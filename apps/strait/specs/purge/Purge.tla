------------------------------- MODULE Purge -------------------------------
\* One project from soft delete to purge, with the two writers that can meet the
\* purge: a create that revives the project by its slug, and a run insert.
\*
\* "rows" stands for the project's child rows below its jobs (runs, secrets,
\* settings and so on) and "job" for the parent rows an insert needs. A run in
\* the model is unfinished.

EXTENDS Naturals

CONSTANTS
  Rows,             \* child rows the project has before it is deleted
  Recheck,          \* TRUE: every purge batch locks the project row and rechecks it
  Marker,           \* TRUE: the first batch marks the project, and revive refuses a marked one
  ProjectLast       \* TRUE: the project row is deleted only after its children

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
  lost        \* TRUE once a purge removed a row of a project that a create then returned

vars == <<project, past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost>>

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

Incomplete == rows < Rows \/ ~job

\* store.DeleteProject: FOR UPDATE on the project, refused while a run is
\* unfinished, then deleted_at is set. One transaction.
Delete ==
  /\ project = "live"
  /\ ~past
  /\ lock = "free"
  /\ runs = 0
  /\ project' = "deleted"
  /\ UNCHANGED <<past, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost>>

\* Thirty days pass.
Age ==
  /\ project = "deleted"
  /\ ~past
  /\ past' = TRUE
  /\ UNCHANGED <<project, marked, rows, job, runs, lock, purger, reviver, inWindow, inserter, lost>>

\* store.ProvisionProject begins. now() is the transaction's start time, so a
\* create that began inside the window still sees it open later.
ReviveBegin ==
  /\ reviver = "idle"
  /\ project = "deleted"
  /\ inWindow' = ~past
  /\ reviver' = "begun"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, purger, inserter, lost>>

\* store.claimProjectSlug: SELECT ... FOR UPDATE of the tombstone.
ReviveLock ==
  /\ reviver = "begun"
  /\ lock = "free"
  /\ IF project = "deleted" /\ inWindow /\ (Marker => ~marked)
     THEN /\ lock' = "revive"
          /\ reviver' = "locked"
     ELSE /\ lock' = lock
          /\ reviver' = "done"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, purger, inWindow, inserter, lost>>

ReviveCommit ==
  /\ reviver = "locked"
  /\ project' = "live"
  /\ lost' = Incomplete
  /\ lock' = "free"
  /\ reviver' = "done"
  /\ UNCHANGED <<past, marked, rows, job, runs, purger, inWindow, inserter>>

\* store.ListPurgeableProjects, outside any transaction.
PurgeList ==
  /\ purger = "idle"
  /\ project = "deleted"
  /\ past
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, lock, reviver, inWindow, inserter, lost>>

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
  /\ UNCHANGED <<project, past, rows, job, runs, reviver, inWindow, inserter, lost>>

\* One bounded batch, children before parents, committed on its own.
PurgeRows ==
  /\ purger = "batch"
  /\ rows > 0
  /\ rows' = rows - 1
  /\ lock' = "free"
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, job, runs, reviver, inWindow, inserter, lost>>

PurgeJob ==
  /\ purger = "batch"
  /\ rows = 0
  /\ job
  /\ ProjectLast \/ project = "gone"
  /\ job' = FALSE
  /\ runs' = 0
  /\ lock' = "free"
  /\ purger' = "listed"
  /\ UNCHANGED <<project, past, marked, rows, reviver, inWindow, inserter, lost>>

PurgeProject ==
  /\ purger = "batch"
  /\ rows = 0
  /\ project # "gone"
  /\ ProjectLast => ~job
  /\ project' = "gone"
  /\ lock' = "free"
  /\ purger' = IF ProjectLast \/ ~job THEN "idle" ELSE "listed"
  /\ UNCHANGED <<past, marked, rows, job, runs, reviver, inWindow, inserter, lost>>

\* The process dies mid batch; the transaction rolls back and the next pass
\* starts from the listing.
PurgeCrash ==
  /\ purger = "batch"
  /\ lock' = "free"
  /\ purger' = "idle"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, reviver, inWindow, inserter, lost>>

\* A wrong order leaves the purger working on a project it can no longer list.
PurgeResume ==
  /\ purger = "listed"
  /\ project = "gone"
  /\ job
  /\ lock = "free"
  /\ ~Recheck \/ ~ProjectLast
  /\ lock' = "purge"
  /\ purger' = "batch"
  /\ UNCHANGED <<project, past, marked, rows, job, runs, reviver, inWindow, inserter, lost>>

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
  /\ UNCHANGED <<project, past, marked, rows, job, runs, purger, reviver, inWindow, lost>>

InsertCommit ==
  /\ inserter = "locked"
  /\ runs' = runs + 1
  /\ lock' = IF lock = "insert" THEN "free" ELSE lock
  /\ inserter' = "done"
  /\ UNCHANGED <<project, past, marked, rows, job, purger, reviver, inWindow, lost>>

\* The run reaches a final state.
RunEnds ==
  /\ runs > 0
  /\ runs' = runs - 1
  /\ UNCHANGED <<project, past, marked, rows, job, lock, purger, reviver, inWindow, inserter, lost>>

Next ==
  \/ Delete \/ Age
  \/ ReviveBegin \/ ReviveLock \/ ReviveCommit
  \/ PurgeList \/ PurgeBegin \/ PurgeRows \/ PurgeJob \/ PurgeProject \/ PurgeCrash \/ PurgeResume
  \/ InsertLock \/ InsertCommit \/ RunEnds

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ project \in {"live", "deleted", "gone"}
  /\ rows \in 0..Rows
  /\ runs \in 0..1
  /\ lock \in {"free", "purge", "revive", "insert"}

\* A project that a create brought back has all of its rows.
RevivedProjectIsWhole == ~lost

\* A live project loses nothing to a purge.
LiveProjectKeepsRows == project = "live" => ~Incomplete

\* A purged project leaves no row behind.
NothingLeftBehind == (project = "gone" /\ purger = "idle") => (rows = 0 /\ ~job /\ runs = 0)

\* No unfinished run belongs to a deleted or purged project.
NoRunWithoutAProject == runs > 0 => project = "live"
=============================================================================
