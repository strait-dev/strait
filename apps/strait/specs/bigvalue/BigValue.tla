------------------------------ MODULE BigValue ------------------------------
\* Values that live in object storage: the row that reserves a key, the upload, the save that refers to
\* it, the sweep of orphans and the delete with the owner. Design model of P5, written before the code.
EXTENDS Integers, FiniteSets

CONSTANTS
  Values,          \* reservations, each made by one try to save a result
  Owners,          \* rows that may refer to a value: step rows, events
  \* The rules. Each Broken configuration turns one off.
  Reserve,         \* a row with the key exists before the upload starts
  LockedSave,      \* the save and the sweep both change the state of that row, so one of them wins
  UploadFirst,     \* a save refers only to a value whose upload was confirmed
  OwnKey,          \* each reservation has a key of its own; FALSE: the key is the one of the step
  KeepRowForLate,  \* the row goes only when no upload can arrive any more
  CountOwners,     \* the delete looks for other rows that refer to the value
  NoTag            \* object storage deletes nothing on its own

None == 0

VARIABLES
  row,       \* value -> "none", "pending", "used", "deleting", "gone"
  object,    \* key -> None, or the value whose bytes it holds
  upload,    \* value -> "none", "open" (the client may send bytes), "sent" (confirmed), "closed"
  refs,      \* owner -> the value it refers to, or None
  alive,     \* owner -> "new", "here", "deleted"
  sure,      \* values whose client heard that the storage has the bytes
  checked    \* values a sweep without the locked row found to be orphans

vars == <<row, object, upload, refs, alive, sure, checked>>
Key(v) == IF OwnKey THEN v ELSE 1

Init ==
  /\ row = [v \in Values |-> "none"] /\ object = [k \in Values |-> None] /\ upload = [v \in Values |-> "none"]
  /\ refs = [o \in Owners |-> None] /\ alive = [o \in Owners |-> "new"] /\ sure = {} /\ checked = {}

\* The server makes a key and a link to upload to it. The link ends after some time.
Start(v) ==
  /\ row[v] = "none" /\ upload[v] = "none"
  /\ row' = [row EXCEPT ![v] = IF Reserve THEN "pending" ELSE "none"] /\ upload' = [upload EXCEPT ![v] = "open"]
  /\ UNCHANGED <<object, refs, alive, checked, sure>>

\* The bytes arrive. They can arrive again, or late, for as long as the link works.
Arrive(v) ==
  /\ upload[v] \in {"open", "sent"} /\ object' = [object EXCEPT ![Key(v)] = v]
  /\ UNCHANGED <<row, upload, refs, alive, checked, sure>>
\* The client has the answer of the storage.
Confirm(v) ==
  /\ upload[v] = "open" /\ object[Key(v)] = v /\ upload' = [upload EXCEPT ![v] = "sent"]
  /\ sure' = sure \cup {v} /\ UNCHANGED <<row, object, refs, alive, checked>>
LinkEnds(v) ==
  /\ upload[v] \in {"open", "sent"} /\ upload' = [upload EXCEPT ![v] = "closed"]
  /\ UNCHANGED <<row, object, refs, alive, checked, sure>>

\* The save of a step, or the insert of an event, with a reference. A kill before it leaves an orphan.
Save(o, v) ==
  /\ alive[o] = "new" /\ refs[o] = None
  /\ IF UploadFirst THEN v \in sure ELSE upload[v] # "none"
  /\ Reserve /\ LockedSave => row[v] \in {"pending", "used"}
  /\ row[v] = "used" => \E p \in Owners : refs[p] = v          \* a second row takes the reference of a first
  /\ refs' = [refs EXCEPT ![o] = v] /\ alive' = [alive EXCEPT ![o] = "here"]
  /\ row' = [row EXCEPT ![v] = IF Reserve THEN "used" ELSE "none"]
  /\ UNCHANGED <<object, upload, checked, sure>>

\* The sweep finds a reservation that is old and not used.
Sweep(v) ==
  /\ Reserve /\ row[v] = "pending"
  /\ IF LockedSave THEN row' = [row EXCEPT ![v] = "deleting"] /\ UNCHANGED checked
                   ELSE checked' = checked \cup {v} /\ UNCHANGED row
  /\ UNCHANGED <<object, upload, refs, alive, sure>>
\* The same as a read and a later write.
SweepLate(v) ==
  /\ v \in checked /\ checked' = checked \ {v} /\ row' = [row EXCEPT ![v] = "deleting"]
  /\ UNCHANGED <<object, upload, refs, alive, sure>>

\* The row that refers to the value is deleted: a run by retention, an event by its own.
DeleteOwner(o) ==
  /\ alive[o] = "here" /\ alive' = [alive EXCEPT ![o] = "deleted"] /\ refs' = [refs EXCEPT ![o] = None]
  /\ LET v == refs[o]
         last == ~\E p \in Owners \ {o} : refs[p] = v
     IN row' = [row EXCEPT ![v] = IF Reserve /\ (last \/ ~CountOwners) THEN "deleting" ELSE @]
  /\ UNCHANGED <<object, upload, checked, sure>>

\* The object is deleted, perhaps many times. A kill between the two steps repeats the first.
DeleteObject(v) ==
  /\ row[v] = "deleting" /\ object[Key(v)] # None /\ object' = [object EXCEPT ![Key(v)] = None]
  /\ UNCHANGED <<row, upload, refs, alive, checked, sure>>
DropRow(v) ==
  /\ row[v] = "deleting" /\ object[Key(v)] = None
  /\ KeepRowForLate => upload[v] = "closed"
  /\ row' = [row EXCEPT ![v] = "gone"]
  /\ UNCHANGED <<object, upload, refs, alive, checked, sure>>

\* A lifecycle rule deletes the object a fixed time after its upload.
TagDeletes(v) ==
  /\ ~NoTag /\ object[v] # None /\ object' = [object EXCEPT ![v] = None]
  /\ UNCHANGED <<row, upload, refs, alive, checked, sure>>

Next ==
  \/ \E v \in Values : Start(v) \/ Arrive(v) \/ Confirm(v) \/ LinkEnds(v) \/ Sweep(v) \/ SweepLate(v)
                       \/ DeleteObject(v) \/ DropRow(v) \/ TagDeletes(v) \/ \E o \in Owners : Save(o, v)
  \/ \E o \in Owners : DeleteOwner(o)
Spec ==
  /\ Init /\ [][Next]_vars
  /\ \A v \in Values : WF_vars(LinkEnds(v)) /\ WF_vars(Sweep(v)) /\ WF_vars(DeleteObject(v)) /\ WF_vars(DropRow(v))

-----------------------------------------------------------------------------
TypeOK ==
  /\ row \in [Values -> {"none", "pending", "used", "deleting", "gone"}]
  /\ object \in [Values -> Values \cup {None}] /\ upload \in [Values -> {"none", "open", "sent", "closed"}]
  /\ refs \in [Owners -> Values \cup {None}] /\ checked \subseteq Values
\* A row never refers to an object that is missing or holds the bytes of another value.
NoBrokenReference == \A o \in Owners : refs[o] # None => object[Key(refs[o])] = refs[o]
\* An object that no row refers to goes away for good.
NoOrphanForEver == \A k \in Values : []<>(object[k] = None \/ \E o \in Owners : refs[o] # None /\ Key(refs[o]) = k)
=============================================================================
