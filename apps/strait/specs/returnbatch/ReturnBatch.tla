---------------------------- MODULE ReturnBatch ----------------------------
(* The ready events of one job at a concurrency limit of one: a consumer reads *)
(* a PgQue batch, claims what it can, returns the rest in one statement, and   *)
(* then finishes the batch.                                                    *)

EXTENDS Naturals

CONSTANTS
  Runs,
  MaxRetries,          \* deliveries before an event goes to the dead letter table
  MaxFaults,           \* consumer crashes and failed returns
  ReturnBeforeAck,     \* FALSE: the batch is finished before its events go back
  ReturnSkipsExisting  \* FALSE: a repeated return adds a second retry row

VARIABLES
  queued,   \* runs with an event waiting for the next tick
  batch,    \* runs with an event in the unfinished batch
  retry,    \* retry_queue rows of each run
  dead,     \* runs with a dead letter row
  claimed,  \* runs that were claimed
  slot,     \* the job's slot is taken
  phase,    \* the consumer: idle, read, or returned
  tries,    \* how often each run's event was redelivered
  faults,
  failed,   \* the return of the batch in hand failed
  dropped   \* runs whose event vanished with a finished batch for no known reason

vars == <<queued, batch, retry, dead, claimed, slot, phase, tries, faults, failed, dropped>>

TypeOK ==
  /\ queued \subseteq Runs /\ batch \subseteq Runs /\ dead \subseteq Runs
  /\ claimed \subseteq Runs /\ dropped \subseteq Runs
  /\ retry \in [Runs -> 0..2]
  /\ tries \in [Runs -> 0..MaxRetries]
  /\ slot \in BOOLEAN /\ failed \in BOOLEAN
  /\ phase \in {"idle", "read", "returned"}
  /\ faults \in 0..MaxFaults

Init ==
  /\ queued = Runs /\ batch = {} /\ dead = {} /\ claimed = {} /\ dropped = {}
  /\ retry = [r \in Runs |-> 0]
  /\ tries = [r \in Runs |-> 0]
  /\ slot = TRUE /\ failed = FALSE /\ phase = "idle" /\ faults = 0

(* An unfinished batch is read again; otherwise a tick makes a new one. Events *)
(* of claimed runs are stale and fall out.                                     *)
Read ==
  /\ phase = "idle"
  /\ batch # {} \/ queued # {}
  /\ batch' = (IF batch # {} THEN batch ELSE queued) \ claimed
  /\ queued' = IF batch # {} THEN queued ELSE {}
  /\ phase' = IF batch' = {} THEN "idle" ELSE "read"
  /\ failed' = FALSE
  /\ UNCHANGED <<retry, dead, claimed, slot, tries, faults, dropped>>

(* A batch that yields a claim keeps its other events for the next read. *)
Claim(r) ==
  /\ phase = "read" /\ ~slot /\ r \in batch
  /\ claimed' = claimed \cup {r}
  /\ batch' = batch \ {r}
  /\ slot' = TRUE
  /\ phase' = "idle"
  /\ UNCHANGED <<queued, retry, dead, tries, faults, failed, dropped>>

(* pgque.nack_many: every event of a batch that yields no claim, at once. *)
Return ==
  /\ phase = "read" /\ slot /\ ReturnBeforeAck
  /\ retry' = [r \in Runs |->
                 IF r \in batch /\ tries[r] < MaxRetries
                 THEN IF ReturnSkipsExisting \/ retry[r] = 0 THEN 1 ELSE 2
                 ELSE retry[r]]
  /\ dead' = dead \cup {r \in batch : tries[r] >= MaxRetries}
  /\ phase' = "returned"
  /\ UNCHANGED <<queued, batch, claimed, slot, tries, faults, failed, dropped>>

(* The statement fails: it is logged and the batch is still finished. *)
ReturnFails ==
  /\ phase = "read" /\ slot /\ ReturnBeforeAck /\ faults < MaxFaults
  /\ failed' = TRUE
  /\ faults' = faults + 1
  /\ phase' = "returned"
  /\ UNCHANGED <<queued, batch, retry, dead, claimed, slot, tries, dropped>>

Ack ==
  /\ IF ReturnBeforeAck THEN phase = "returned" ELSE phase = "read" /\ slot
  /\ dropped' = dropped \cup
       {r \in batch : retry[r] = 0 /\ r \notin dead /\ r \notin queued /\ ~failed}
  /\ batch' = {}
  /\ phase' = "idle"
  /\ UNCHANGED <<queued, retry, dead, claimed, slot, tries, faults, failed>>

Crash ==
  /\ phase # "idle" /\ faults < MaxFaults
  /\ phase' = "idle"
  /\ faults' = faults + 1
  /\ UNCHANGED <<queued, batch, retry, dead, claimed, slot, tries, failed, dropped>>

(* maint_retry_events. *)
Redeliver(r) ==
  /\ retry[r] > 0
  /\ retry' = [retry EXCEPT ![r] = @ - 1]
  /\ queued' = queued \cup {r}
  /\ tries' = [tries EXCEPT ![r] = IF @ < MaxRetries THEN @ + 1 ELSE @]
  /\ UNCHANGED <<batch, dead, claimed, slot, phase, faults, failed, dropped>>

(* The claimed run ends and frees the slot. *)
Release ==
  /\ slot
  /\ slot' = FALSE
  /\ UNCHANGED <<queued, batch, retry, dead, claimed, phase, tries, faults, failed, dropped>>

(* ReconcileReadyRuns sends a queued run that has no live event again. *)
Reconcile(r) ==
  /\ r \notin claimed /\ r \notin queued /\ r \notin batch /\ retry[r] = 0
  /\ queued' = queued \cup {r}
  /\ dead' = dead \ {r}
  /\ tries' = [tries EXCEPT ![r] = 0]
  /\ UNCHANGED <<batch, retry, claimed, slot, phase, faults, failed, dropped>>

Next ==
  \/ Read \/ Return \/ ReturnFails \/ Ack \/ Crash \/ Release
  \/ \E r \in Runs : Claim(r) \/ Redeliver(r) \/ Reconcile(r)

Fairness ==
  /\ WF_vars(Read) /\ WF_vars(Return) /\ WF_vars(Ack) /\ WF_vars(Release)
  /\ \A r \in Runs : SF_vars(Claim(r)) /\ WF_vars(Redeliver(r)) /\ WF_vars(Reconcile(r))

Spec == Init /\ [][Next]_vars /\ Fairness

(* A finished batch loses no event unless its return failed. *)
NoEventDropped == dropped = {}
(* Reading a batch again does not multiply its events. *)
OneRetryRow == \A r \in Runs : retry[r] <= 1
EveryRunClaimed == <>(claimed = Runs)
=============================================================================
