------------------------------ MODULE BigValue ------------------------------
\* Values in object storage, from the reservation to the delete: the upload, the
\* transaction of each owner that takes a value, the delete of an owner, and
\* sweeps that overlap.
\*
\* "row" is the state column of the big_values row. "due" says sweep_after has
\* passed. "flight" says that object storage can still take the upload, which ends
\* at upload_ends_at. "refs" are the rows of big_value_refs. A kill, a pause or a
\* lost answer can come between any two steps.

EXTENDS Naturals

CONSTANTS
  Values,           \* uploads, each with a row of its own
  Owners,           \* the runs, steps and events that can take a value
  CopyOwners,       \* owners that write a reference they got from another owner or from the uploader:
                    \* the output of a workflow call and the result of a child in its parent's journal
  Sweepers,         \* the processes that sweep
  Crashes,          \* how many processes may die
  \* The rules. Each Broken configuration turns one off.
  ReserveFirst,     \* a row exists before the first byte is sent
  ObjectFirst,      \* the row says stored only after the object is stored
  OwnKey,           \* each upload has a key of its own; FALSE: the key is the one of the step
  TakeChecks,       \* an owner takes only a value in state stored or used
  CountOwners,      \* a sweep looks for owners of the value
  CountUnderLock,   \* it looks after it has the lock of the row, in a statement of its own
  WaitForUpload,    \* no value is due while object storage can still take its upload
  NoTag,            \* object storage deletes nothing on its own
  SweepsRun,        \* a sweep runs again and again
  TakeOnCopy,       \* a copy of a reference takes the value as Take does; FALSE: it writes the key alone
  \* The input of an invoke: the parent run uploads it, the opening writes its reference into the wait, and a
  \* timer starts the child later, perhaps much later. None for both leaves the invoke out.
  InvokeParent,     \* the owner that opens the invoke
  InvokeChild,      \* the owner the start creates, which takes the value from the parent
  LateOwners,       \* owners that write the reference in one transaction and take the value in a later one, as a
                    \* pipeline step that ends first and takes its output afterwards; {}: nobody does
  TakeAtOpen        \* the opening makes the parent an owner of the value; FALSE: it writes the reference alone

None == 0

VARIABLES
  row,      \* value -> "none", "uploading", "stored", "used", "deleting" or "gone"
  due,      \* value -> sweep_after has passed
  object,   \* key -> None, or the value whose bytes it holds
  flight,   \* value -> its upload can still reach storage, for the first time or again
  put,      \* value -> "idle", "sending", "done" or "dead"
  landed,   \* values whose bytes reached storage, so the uploader can hear of it
  got,      \* values whose uploader holds the reference
  refs,     \* owner -> the value it refers to, or None
  copies,   \* owner -> the value it refers to without a row of big_value_refs, or None
  pending,  \* the value whose reference the open invoke wait holds for its child, or None
  owner,    \* owner -> "new", "here" or "deleted"
  sweep,    \* sweeper -> [at, value, free]; free: the value had no owner when it was read
  crashes

vars == <<row, due, object, flight, put, landed, got, refs, owner, sweep, crashes, copies, pending>>
upload == <<flight, put, landed, got>>
people == <<refs, owner, copies, pending>>
Invokers == {InvokeParent, InvokeChild} \ {None}

Key(v) == IF OwnKey THEN v ELSE 1
Free(v) == \A o \in Owners : refs[o] # v
Idle == [at |-> "idle", value |-> None, free |-> FALSE]

Init ==
  /\ row = [v \in Values |-> "none"]
  /\ due = [v \in Values |-> FALSE]
  /\ object = [k \in Values |-> None]
  /\ flight = [v \in Values |-> FALSE]
  /\ put = [v \in Values |-> "idle"]
  /\ landed = {}
  /\ got = {}
  /\ refs = [o \in Owners |-> None]
  /\ copies = [o \in Owners |-> None]
  /\ owner = [o \in Owners |-> "new"]
  /\ pending = None
  /\ sweep = [s \in Sweepers |-> Idle]
  /\ crashes = 0

\* Values.reserve: the row is committed before the first byte is sent.
Reserve(v) ==
  /\ put[v] = "idle"
  /\ row' = [row EXCEPT ![v] = IF ReserveFirst THEN "uploading" ELSE "none"]
  /\ flight' = [flight EXCEPT ![v] = TRUE]
  /\ put' = [put EXCEPT ![v] = "sending"]
  /\ UNCHANGED <<due, object, landed, got, people, sweep, crashes>>

\* Object storage stores the bytes, also when the process that sent them is dead,
\* and perhaps once more later.
Land(v) ==
  /\ flight[v]
  /\ object' = [object EXCEPT ![Key(v)] = v]
  /\ landed' = landed \cup {v}
  /\ UNCHANGED <<row, due, flight, put, got, people, sweep, crashes>>

\* upload_ends_at passes.
UploadEnds(v) ==
  /\ flight[v]
  /\ flight' = [flight EXCEPT ![v] = FALSE]
  /\ UNCHANGED <<row, due, object, put, landed, got, people, sweep, crashes>>

\* The process dies, or loses the answer. Its bytes may still arrive.
PutCrash(v) ==
  /\ put[v] = "sending"
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ put' = [put EXCEPT ![v] = "dead"]
  /\ UNCHANGED <<row, due, object, flight, landed, got, people, sweep>>

\* Values.markStored. It changes nothing when a sweep took the reservation of a
\* process that stood still for longer than the grace.
MarkStored(v) ==
  /\ put[v] = "sending"
  /\ ObjectFirst => v \in landed
  /\ put' = [put EXCEPT ![v] = "done"]
  /\ IF row[v] = "uploading" \/ ~ReserveFirst
     THEN /\ row' = [row EXCEPT ![v] = "stored"]
          /\ due' = [due EXCEPT ![v] = FALSE]
          /\ got' = got \cup {v}
     ELSE UNCHANGED <<row, due, got>>
  /\ UNCHANGED <<object, flight, landed, people, sweep, crashes>>

\* store.TakeBigValues in the transaction that writes the owner. The lock of the
\* row is held until that transaction commits, so it is one step here. The
\* reference comes from the uploader or from another owner.
Take(o, v) ==
  /\ owner[o] = "new"
  /\ o \notin Invokers
  /\ v \in got \/ ~Free(v)
  /\ row[v] \in {"stored", "used"} \/ ~TakeChecks
  /\ IF (o \in CopyOwners /\ ~TakeOnCopy) \/ o \in LateOwners
     \* The code before the fix: decider.decideOutcome wrote the output_ref of a workflow call into runs.result_ref,
     \* and childResult the result_ref of a child into its parent's journal row, with no TakeBigValues.
     THEN /\ copies' = [copies EXCEPT ![o] = v]
          /\ owner' = [owner EXCEPT ![o] = "here"]
          /\ UNCHANGED <<refs, row, due>>
     ELSE /\ refs' = [refs EXCEPT ![o] = v]
          /\ owner' = [owner EXCEPT ![o] = "here"]
          /\ row' = [row EXCEPT ![v] = IF @ \in {"stored", "used"} THEN "used" ELSE @]
          /\ due' = [due EXCEPT ![v] = IF row[v] \in {"stored", "used"} THEN FALSE ELSE @]
          /\ UNCHANGED copies
  /\ UNCHANGED <<object, upload, sweep, crashes, pending>>

\* The later transaction of an owner in LateOwners. The process can die before it, and a sweep can come first.
TakeLater(o) ==
  /\ o \in LateOwners /\ owner[o] = "here" /\ copies[o] # None
  /\ row[copies[o]] \in {"stored", "used"}
  /\ refs' = [refs EXCEPT ![o] = copies[o]]
  /\ copies' = [copies EXCEPT ![o] = None]
  /\ row' = [row EXCEPT ![copies[o]] = "used"]
  /\ due' = [due EXCEPT ![copies[o]] = FALSE]
  /\ UNCHANGED <<object, upload, owner, sweep, crashes, pending>>

\* The statement that deletes the owner drops its reference and asks for a sweep.
\* sweep_after is now, or upload_ends_at when that is later: Lapse is either.
DeleteOwner(o) ==
  /\ owner[o] = "here"
  /\ owner' = [owner EXCEPT ![o] = "deleted"]
  /\ refs' = [refs EXCEPT ![o] = None]
  /\ copies' = [copies EXCEPT ![o] = None]
  /\ row' = IF refs[o] = None THEN row ELSE [row EXCEPT ![refs[o]] = IF @ = "used" THEN "stored" ELSE @]
  \* The waits of a run go with it, and a child that has not started never starts.
  /\ pending' = IF o = InvokeParent THEN None ELSE pending
  /\ UNCHANGED <<due, object, upload, sweep, crashes>>

\* store.OpenWorkflowWaits: the save that opens an invoke whose input_ref names a value the parent uploaded
\* (workflowOpenPlan.takeInvokeInputs, then the write of the wait with the reference in its invoke column). With
\* TakeAtOpen the parent takes the value in that transaction, all or none, before anything is written.
OpenInvoke(v) ==
  /\ InvokeParent # None
  /\ owner[InvokeParent] = "new"
  /\ v \in got
  /\ row[v] \in {"stored", "used"} \/ ~TakeChecks
  /\ owner' = [owner EXCEPT ![InvokeParent] = "here"]
  /\ pending' = v
  /\ IF TakeAtOpen
     THEN /\ refs' = [refs EXCEPT ![InvokeParent] = v]
          /\ row' = [row EXCEPT ![v] = IF @ \in {"stored", "used"} THEN "used" ELSE @]
          /\ due' = [due EXCEPT ![v] = IF row[v] \in {"stored", "used"} THEN FALSE ELSE @]
     ELSE UNCHANGED <<refs, row, due>>
  /\ UNCHANGED <<object, upload, sweep, crashes, copies>>

\* store.StartWorkflowChildAdmitted, from the timer of the wait: the parent row is locked, and the insert of the
\* child takes the value from the parent (insertJobChild through attachRunPayload, insertWorkflowChild through
\* attachWorkflowPayload). A value that is not there fails the start, and the child never gets its input.
StartChild ==
  /\ InvokeChild # None
  /\ pending # None
  /\ owner[InvokeParent] = "here"
  /\ owner[InvokeChild] = "new"
  /\ row[pending] \in {"stored", "used"} \/ ~TakeChecks
  /\ refs' = [refs EXCEPT ![InvokeChild] = pending]
  /\ owner' = [owner EXCEPT ![InvokeChild] = "here"]
  /\ row' = [row EXCEPT ![pending] = IF @ \in {"stored", "used"} THEN "used" ELSE @]
  /\ due' = [due EXCEPT ![pending] = IF row[pending] \in {"stored", "used"} THEN FALSE ELSE @]
  /\ pending' = None
  /\ UNCHANGED <<object, upload, sweep, crashes, copies>>

\* sweep_after passes: the grace of a value without an owner, or a sweep's lease.
Lapse(v) ==
  /\ row[v] \in {"uploading", "stored", "deleting"}
  /\ ~due[v]
  /\ WaitForUpload => ~flight[v]
  /\ due' = [due EXCEPT ![v] = TRUE]
  /\ UNCHANGED <<row, object, upload, people, sweep, crashes>>

\* Values.claim reads due rows without a lock.
SweepRead(s, v) ==
  /\ sweep[s].at = "idle"
  /\ due[v]
  /\ row[v] \notin {"none", "gone"}
  /\ sweep' = [sweep EXCEPT ![s] = [at |-> "read", value |-> v, free |-> Free(v)]]
  /\ UNCHANGED <<row, due, object, upload, people, crashes>>

\* It locks them, checks again that they are due, looks for owners, and commits.
SweepClaim(s) ==
  /\ sweep[s].at = "read"
  /\ LET v == sweep[s].value
         free == ~CountOwners \/ (IF CountUnderLock THEN Free(v) ELSE sweep[s].free)
     IN IF (due[v] \/ ~CountUnderLock) /\ row[v] # "gone"
        THEN /\ row' = [row EXCEPT ![v] = IF free THEN "deleting" ELSE "used"]
             /\ due' = [due EXCEPT ![v] = FALSE]
             /\ sweep' = [sweep EXCEPT ![s] = IF free THEN [@ EXCEPT !.at = "claimed"] ELSE Idle]
        ELSE /\ sweep' = [sweep EXCEPT ![s] = Idle]
             /\ UNCHANGED <<row, due>>
  /\ UNCHANGED <<object, upload, people, crashes>>

\* Objects.Delete, which succeeds when there is no object.
SweepRemove(s) ==
  /\ sweep[s].at = "claimed"
  /\ object' = [object EXCEPT ![Key(sweep[s].value)] = None]
  /\ sweep' = [sweep EXCEPT ![s] = [@ EXCEPT !.at = "removed"]]
  /\ UNCHANGED <<row, due, upload, people, crashes>>

\* Values.forget deletes the row. A sweep that stood still past its lease finds
\* the row gone, or removes what another sweep would remove.
SweepForget(s) ==
  /\ sweep[s].at = "removed"
  /\ LET v == sweep[s].value
     IN /\ row' = [row EXCEPT ![v] = IF @ = "deleting" THEN "gone" ELSE @]
        /\ due' = [due EXCEPT ![v] = IF row'[v] = "gone" THEN FALSE ELSE @]
  /\ sweep' = [sweep EXCEPT ![s] = Idle]
  /\ UNCHANGED <<object, upload, people, crashes>>

\* The sweep dies, or object storage refuses the delete.
SweepCrash(s) ==
  /\ sweep[s].at # "idle"
  /\ crashes < Crashes
  /\ crashes' = crashes + 1
  /\ sweep' = [sweep EXCEPT ![s] = Idle]
  /\ UNCHANGED <<row, due, object, upload, people>>

\* A lifecycle rule of the bucket deletes the object some time after its upload.
TagDeletes(v) ==
  /\ ~NoTag
  /\ object[v] # None
  /\ object' = [object EXCEPT ![v] = None]
  /\ UNCHANGED <<row, due, upload, people, sweep, crashes>>

SweepStep(s) ==
  (\E v \in Values : SweepRead(s, v)) \/ SweepClaim(s) \/ SweepRemove(s) \/ SweepForget(s)

Next ==
  \/ \E v \in Values :
       \/ Reserve(v) \/ Land(v) \/ UploadEnds(v) \/ PutCrash(v) \/ MarkStored(v) \/ Lapse(v) \/ TagDeletes(v)
       \/ \E o \in Owners : Take(o, v)
       \/ OpenInvoke(v)
  \/ StartChild
  \/ \E o \in Owners : DeleteOwner(o) \/ TakeLater(o)
  \/ \E s \in Sweepers : SweepStep(s) \/ SweepCrash(s)

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ \A v \in Values : WF_vars(UploadEnds(v)) /\ WF_vars(Lapse(v))
  /\ SweepsRun => \A s \in Sweepers : WF_vars(SweepStep(s))

TypeOK ==
  /\ row \in [Values -> {"none", "uploading", "stored", "used", "deleting", "gone"}]
  /\ object \in [Values -> Values \cup {None}]
  /\ put \in [Values -> {"idle", "sending", "done", "dead"}]
  /\ refs \in [Owners -> Values \cup {None}]
  /\ owner \in [Owners -> {"new", "here", "deleted"}]
  /\ copies \in [Owners -> Values \cup {None}]
  /\ pending \in Values \cup {None}
  /\ crashes \in 0..Crashes

\* An owner refers to a value that is there, holds its bytes, and stays there.
ReferenceHasItsObject ==
  \A o \in Owners :
    /\ refs[o] # None =>
         /\ object[Key(refs[o])] = refs[o]
         /\ row[refs[o]] \in {"stored", "used"}
    /\ copies[o] # None => object[Key(copies[o])] = copies[o]

\* The input an open invoke holds for its child is there until the child starts and takes it, however long the timer
\* of the start takes (WFL-006).
InvokeInputHasItsObject ==
  pending # None =>
    /\ row[pending] \in {"stored", "used"}
    /\ object[Key(pending)] = pending

\* A value that can be read has its object.
ReadableHasItsObject == \A v \in Values : row[v] \in {"stored", "used"} => object[Key(v)] = v

\* Every object that exists has a row, so a sweep can find it without a listing.
EveryObjectIsKnown == \A k \in Values : object[k] # None => row[object[k]] \notin {"none", "gone"}

\* In the end an object exists only while an owner refers to it.
NoOrphanForEver == <>[](\A k \in Values : object[k] # None => \E o \in Owners : refs[o] = object[k])
=============================================================================
