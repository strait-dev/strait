----------------------------- MODULE RecordKeys -----------------------------
(* The key that signs the entries of one project's chain. Two processes work  *)
(* under the head lock, each in a transaction that appends, may rotate to the *)
(* next epoch, and then commits or rolls back. The first append of epoch 0    *)
(* derives the key from the root of its process and stores it as a row, and a *)
(* rotation does the same for epoch 1. A process remembers what it opened,    *)
(* also when the transaction rolls back.                                      *)

EXTENDS Naturals, Sequences

CONSTANTS
  Roots,              \* <<root of process 1, root of process 2>>: INTERNAL_SECRET of each
  ChecksRow,          \* FALSE: a remembered key is used for its epoch, whatever row is stored
  ReadsStoredKey,     \* FALSE: a process signs with the key of its own root whatever is stored
  MaxEntries, MaxRollbacks

VARIABLES
  rows,       \* the committed audit_signing_keys: one row for each epoch, or NoRow
  epoch,      \* the committed key_epoch of the head
  entries,    \* the committed entries in seq order: the epoch and the key that signed each
  cache,      \* cache[p][e]: the row process p remembers the key of, or NoRow
  holder,     \* the process that holds the head lock, 0 for none
  txRows, txEpoch, txEntries,   \* what the open transaction sees and will commit
  sealed,     \* rows sealed so far. Each is sealed with its own nonce, so no two are equal
  rollbacks

tx == <<txRows, txEpoch, txEntries>>
vars == <<rows, epoch, entries, cache, holder, tx, sealed, rollbacks>>
Procs == 1..2
Epochs == 0..1
TwoRoots == <<1, 2>>
NoRow == [root |-> 0, id |-> 0]

TypeOK ==
  /\ holder \in 0..2 /\ epoch \in Epochs /\ txEpoch \in Epochs
  /\ rollbacks \in 0..MaxRollbacks /\ sealed \in Nat
  /\ \A e \in Epochs : /\ rows[e] \in [root : 0..2, id : 0..sealed]
                       /\ txRows[e] \in [root : 0..2, id : 0..sealed]
                       /\ \A p \in Procs : cache[p][e] \in [root : 0..2, id : 0..sealed]

Init ==
  /\ rows = [e \in Epochs |-> NoRow] /\ epoch = 0 /\ entries = <<>>
  /\ cache = [p \in Procs |-> [e \in Epochs |-> NoRow]]
  /\ holder = 0 /\ txRows = rows /\ txEpoch = 0 /\ txEntries = <<>>
  /\ sealed = 0 /\ rollbacks = 0

Begin(p) ==
  /\ holder = 0 /\ Len(entries) < MaxEntries
  /\ holder' = p /\ txRows' = rows /\ txEpoch' = epoch /\ txEntries' = entries
  /\ UNCHANGED <<rows, epoch, entries, cache, sealed, rollbacks>>

NewRow == [root |-> Roots[holder], id |-> sealed + 1]

Append_ ==
  /\ holder # 0 /\ Len(txEntries) < MaxEntries
  /\ LET row == IF txRows[txEpoch] = NoRow THEN NewRow ELSE txRows[txEpoch]
         known == cache[holder][txEpoch]
         usable == /\ txRows[txEpoch] # NoRow /\ known # NoRow
                   /\ (ChecksRow => known = row)
         used == IF usable THEN known ELSE row
         key == IF ReadsStoredKey THEN used.root ELSE Roots[holder]
     IN /\ txRows' = [txRows EXCEPT ![txEpoch] = row]
        /\ sealed' = IF row = NewRow THEN sealed + 1 ELSE sealed
        /\ cache' = [cache EXCEPT ![holder][txEpoch] = used]
        /\ txEntries' = Append(txEntries, [epoch |-> txEpoch, key |-> key])
  /\ UNCHANGED <<rows, epoch, entries, holder, txEpoch, rollbacks>>

Rotate ==
  /\ holder # 0 /\ txEpoch = 0
  /\ txEpoch' = 1 /\ txRows' = [txRows EXCEPT ![1] = NewRow] /\ sealed' = sealed + 1
  /\ UNCHANGED <<rows, epoch, entries, cache, holder, txEntries, rollbacks>>

Commit ==
  /\ holder # 0 /\ txEntries # entries
  /\ rows' = txRows /\ epoch' = txEpoch /\ entries' = txEntries /\ holder' = 0
  /\ UNCHANGED <<cache, tx, sealed, rollbacks>>

Rollback ==
  /\ holder # 0 /\ rollbacks < MaxRollbacks
  /\ rollbacks' = rollbacks + 1 /\ holder' = 0
  /\ txRows' = rows /\ txEpoch' = epoch /\ txEntries' = entries
  /\ UNCHANGED <<rows, epoch, entries, cache, sealed>>

Done == holder = 0 /\ Len(entries) = MaxEntries /\ UNCHANGED vars

Next == Append_ \/ Rotate \/ Commit \/ Rollback \/ Done \/ \E p \in Procs : Begin(p)

Spec == Init /\ [][Next]_vars

(* The verifier reads the one stored key of its epoch for every entry. *)
EveryEntryVerifies == \A i \in DOMAIN entries : entries[i].key = rows[entries[i].epoch].root
=============================================================================
