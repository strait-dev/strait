------------------------------ MODULE RowEdit ------------------------------
(* Edits of different settings of one row. An edit reads the row, changes  *)
(* its copy and writes every setting. A direct writer, such as a batch     *)
(* disable, changes one setting in place.                                  *)
EXTENDS Naturals, FiniteSets
CONSTANTS
  Editors,    \* requests that each change a setting of their own
  Compare,    \* what a write compares with its copy: "stamp" the time of the last change,
              \* "version" the number only edits raise, "none" nothing
  Again,      \* a write that finds a newer row: "locked" the edit runs again from the locked row,
              \* "unlocked" it runs again without the lock
  TreeFirst   \* the second run takes the lock of the project before the row, as a write does

VARIABLES
  row,        \* the settings that were changed
  stamp,      \* changes of the row
  version,    \* edits of the row
  copy,       \* what each edit read
  pc,         \* where each edit is
  tree,       \* who holds the lock of the project's tree of rows
  held,       \* who holds the row
  direct      \* the direct writer has run

vars == <<row, stamp, version, copy, pc, tree, held, direct>>

Nobody == "nobody"
Direct == "direct"

Init ==
  /\ row = {}
  /\ stamp = 0
  /\ version = 0
  /\ copy = [e \in Editors |-> [row |-> {}, stamp |-> 0, version |-> 0]]
  /\ pc = [e \in Editors |-> "read"]
  /\ tree = Nobody
  /\ held = Nobody
  /\ direct = FALSE

Go(e, to) == pc' = [pc EXCEPT ![e] = to]
Take(e) == copy' = [copy EXCEPT ![e] = [row |-> row, stamp |-> stamp, version |-> version]]

Read(e) ==
  /\ pc[e] = "read"
  /\ Take(e)
  /\ Go(e, "tree")
  /\ UNCHANGED <<row, stamp, version, tree, held, direct>>

LockTree(e) ==
  /\ pc[e] \in {"tree", "tree again"}
  /\ tree \in {Nobody, e}
  /\ tree' = e
  /\ Go(e, IF pc[e] = "tree" THEN "write" ELSE "write again")
  /\ UNCHANGED <<row, stamp, version, copy, held, direct>>

Same(e) ==
  CASE Compare = "stamp"   -> copy[e].stamp = stamp
    [] Compare = "version" -> copy[e].version = version
    [] OTHER               -> TRUE

\* The write waits for the row, compares and commits, which releases every lock. A refused write rolls
\* back to its savepoint, which releases them too.
Write(e) ==
  /\ pc[e] \in {"write", "write again"}
  /\ held \in {Nobody, e}
  /\ IF Same(e) THEN
       /\ row' = copy[e].row \cup {e}
       /\ stamp' = stamp + 1
       /\ version' = version + 1
       /\ Go(e, "done")
     ELSE
       /\ Go(e, IF pc[e] = "write again" THEN "refused"
                ELSE IF Again = "unlocked" THEN "read again" ELSE "lock")
       /\ UNCHANGED <<row, stamp, version>>
  /\ tree' = Nobody
  /\ held' = Nobody
  /\ UNCHANGED <<copy, direct>>

\* The second run holds the row before it reads it.
LockTreeThenRow(e) ==
  /\ pc[e] = "lock"
  /\ IF TreeFirst /\ tree # e THEN
       /\ tree = Nobody
       /\ tree' = e
       /\ UNCHANGED <<held, pc>>
     ELSE
       /\ held = Nobody
       /\ held' = e
       /\ Go(e, "read again")
       /\ UNCHANGED tree
  /\ UNCHANGED <<row, stamp, version, copy, direct>>

ReadAgain(e) ==
  /\ pc[e] = "read again"
  /\ Take(e)
  /\ Go(e, "tree again")
  /\ UNCHANGED <<row, stamp, version, tree, held, direct>>

DirectWrite ==
  /\ ~direct
  /\ held = Nobody
  /\ row' = row \cup {Direct}
  /\ stamp' = stamp + 1
  /\ direct' = TRUE
  /\ UNCHANGED <<version, copy, pc, tree, held>>

Over == direct /\ \A e \in Editors : pc[e] \in {"done", "refused"}

Next ==
  \/ \E e \in Editors : Read(e) \/ LockTree(e) \/ Write(e) \/ LockTreeThenRow(e) \/ ReadAgain(e)
  \/ DirectWrite
  \/ (Over /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

TypeOK ==
  /\ row \subseteq Editors \cup {Direct}
  /\ stamp \in Nat /\ version \in Nat
  /\ tree \in Editors \cup {Nobody} /\ held \in Editors \cup {Nobody}
  /\ direct \in BOOLEAN

\* Every change that was answered stands.
NoLostChange ==
  /\ \A e \in Editors : pc[e] = "done" => e \in row
  /\ direct => Direct \in row

\* No edit is refused because of another one.
NoRefusal == \A e \in Editors : pc[e] # "refused"
=============================================================================
