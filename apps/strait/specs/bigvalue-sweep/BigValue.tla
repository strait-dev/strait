------------------------------ MODULE BigValue ------------------------------
\* One big value from its reservation to its delete: the upload, the transaction
\* that stores a reference to it, the delete of its run, and two sweeps.
\*
\* "row" is the state column of the big_values row. "due" says sweep_after has
\* passed. "object" is the object in storage. "ref" is a committed reference in a
\* row of the run engine. A kill, a pause or a lost answer can come between any
\* two steps.

EXTENDS Naturals

CONSTANTS
  Sweepers,         \* the processes that sweep
  Crashes,          \* how many processes may die
  ReserveFirst,     \* TRUE: a row exists before the first byte is sent
  ObjectFirst,      \* TRUE: the row says stored only after the object is stored
  UseChecks,        \* TRUE: a reference is stored only to a value in state stored
  Recheck,          \* TRUE: the claim of a sweep checks the row again under its lock
  LeaveUploads,     \* TRUE: the delete of a run leaves an upload in flight alone
  GraceCoversUpload,\* TRUE: a reservation outlives every request sent for it
  SweepsRun         \* TRUE: a sweep runs again and again

VARIABLES
  row,      \* "none", "uploading", "stored", "used" or "deleting"
  due,      \* sweep_after has passed
  object,   \* the object exists
  flight,   \* the upload request can still reach storage
  put,      \* "idle", "sending", "done" or "dead"
  got,      \* the caller holds the reference
  ref,      \* a committed row of the run holds the reference
  run,      \* "live" or "deleted"
  sweep,    \* per sweeper: "idle", "read", "claimed" or "removed"
  crashes

vars == <<row, due, object, flight, put, got, ref, run, sweep, crashes>>

Init ==
  /\ row = "none"
  /\ due = FALSE
  /\ object = FALSE
  /\ flight = FALSE
  /\ put = "idle"
  /\ got = FALSE
  /\ ref = FALSE
  /\ run = "live"
  /\ sweep = [s \in Sweepers |-> "idle"]
  /\ crashes = 0

\* Values.reserve: the row is committed before the first byte is sent.
Reserve ==
  /\ put = "idle"
  /\ row' = IF ReserveFirst THEN "uploading" ELSE "none"
  /\ due' = FALSE
  /\ flight' = TRUE
  /\ put' = "sending"
  /\ UNCHANGED <<object, got, ref, run, sweep, crashes>>

\* Object storage stores the object, also when the process that sent it is dead.
Land ==
  /\ flight
  /\ object' = TRUE
  /\ flight' = FALSE
  /\ UNCHANGED <<row, due, put, got, ref, run, sweep, crashes>>

\* The request fails and storage kept nothing.
UploadFails ==
  /\ put = "sending"
  /\ flight
  /\ flight' = FALSE
  /\ put' = "done"
  /\ UNCHANGED <<row, due, object, got, ref, run, sweep, crashes>>

\* The process dies, or loses the answer. Its request may still land.
PutCrash ==
  /\ put = "sending"
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ put' = "dead"
  /\ UNCHANGED <<row, due, object, flight, got, ref, run, sweep>>

\* Values.markStored. It changes nothing when a sweep took the reservation of a
\* process that stood still for longer than the grace.
MarkStored ==
  /\ put = "sending"
  /\ ObjectFirst => ~flight
  /\ put' = "done"
  /\ IF row = "uploading" \/ ~ReserveFirst
     THEN /\ row' = "stored"
          /\ due' = FALSE
          /\ got' = TRUE
     ELSE UNCHANGED <<row, due, got>>
  /\ UNCHANGED <<object, flight, ref, run, sweep, crashes>>

\* Values.Use in the transaction that stores the reference. The row lock is held
\* until that transaction commits, so the two writes are one step here.
Use ==
  /\ got
  /\ ~ref
  /\ run = "live"
  /\ IF row = "stored" \/ ~UseChecks
     THEN /\ ref' = TRUE
          /\ row' = IF row = "stored" THEN "used" ELSE row
          /\ due' = IF row = "stored" THEN FALSE ELSE due
          /\ UNCHANGED got
     ELSE /\ got' = FALSE
          /\ UNCHANGED <<ref, row, due>>
  /\ UNCHANGED <<object, flight, put, run, sweep, crashes>>

\* Values.Release in the transaction that deletes the run and its references.
DeleteRun ==
  /\ run = "live"
  /\ run' = "deleted"
  /\ ref' = FALSE
  /\ IF row \in {"stored", "used"} \/ (row = "uploading" /\ ~LeaveUploads)
     THEN /\ row' = "deleting"
          /\ due' = TRUE
     ELSE UNCHANGED <<row, due>>
  /\ UNCHANGED <<object, flight, put, got, sweep, crashes>>

\* Time passes: the grace of an unused value, or the lease of a sweep, ends.
Lapse ==
  /\ row \in {"uploading", "stored", "deleting"}
  /\ ~due
  /\ ~(GraceCoversUpload /\ row = "uploading" /\ flight)
  /\ due' = TRUE
  /\ UNCHANGED <<row, object, flight, put, got, ref, run, sweep, crashes>>

\* Values.Sweep reads due rows without a lock.
SweepRead(s) ==
  /\ sweep[s] = "idle"
  /\ row # "none"
  /\ due
  /\ sweep' = [sweep EXCEPT ![s] = "read"]
  /\ UNCHANGED <<row, due, object, flight, put, got, ref, run, crashes>>

\* It locks them, checks again that they are due, and commits the claim.
SweepClaim(s) ==
  /\ sweep[s] = "read"
  /\ IF row # "none" /\ (due \/ ~Recheck)
     THEN /\ row' = "deleting"
          /\ due' = FALSE
          /\ sweep' = [sweep EXCEPT ![s] = "claimed"]
     ELSE /\ sweep' = [sweep EXCEPT ![s] = "idle"]
          /\ UNCHANGED <<row, due>>
  /\ UNCHANGED <<object, flight, put, got, ref, run, crashes>>

\* Objects.Delete, which succeeds when there is no object.
SweepRemove(s) ==
  /\ sweep[s] = "claimed"
  /\ object' = FALSE
  /\ sweep' = [sweep EXCEPT ![s] = "removed"]
  /\ UNCHANGED <<row, due, flight, put, got, ref, run, crashes>>

\* Values.forget deletes the row. A sweep that stood still past its lease finds
\* the row gone, or removes what another sweep would remove.
SweepForget(s) ==
  /\ sweep[s] = "removed"
  /\ row' = IF row = "deleting" THEN "none" ELSE row
  /\ due' = IF row' = "none" THEN FALSE ELSE due
  /\ sweep' = [sweep EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<object, flight, put, got, ref, run, crashes>>

\* The sweep dies, or object storage refuses the delete.
SweepCrash(s) ==
  /\ sweep[s] # "idle"
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ sweep' = [sweep EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<row, due, object, flight, put, got, ref, run>>

SweepStep(s) == SweepRead(s) \/ SweepClaim(s) \/ SweepRemove(s) \/ SweepForget(s)

Next ==
  \/ Reserve \/ Land \/ UploadFails \/ PutCrash \/ MarkStored
  \/ Use \/ DeleteRun \/ Lapse
  \/ \E s \in Sweepers : SweepStep(s) \/ SweepCrash(s)

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(Land)
  /\ WF_vars(MarkStored)
  /\ WF_vars(Lapse)
  /\ SweepsRun => \A s \in Sweepers : WF_vars(SweepStep(s))

TypeOK ==
  /\ row \in {"none", "uploading", "stored", "used", "deleting"}
  /\ put \in {"idle", "sending", "done", "dead"}
  /\ run \in {"live", "deleted"}
  /\ sweep \in [Sweepers -> {"idle", "read", "claimed", "removed"}]
  /\ crashes \in 0..Crashes

\* A committed reference points to a value that is there, and stays there.
ReferenceHasItsObject == ref => (object /\ row = "used")

\* A value that can be read has its object.
ReadableHasItsObject == row \in {"stored", "used"} => object

\* Every object that exists has a row, so a sweep can find it without a listing.
EveryObjectIsKnown == object => row # "none"

\* In the end an object exists only while something refers to it.
NoOrphanForEver == <>[](object => ref)
=============================================================================
