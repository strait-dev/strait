---------------------------- MODULE ReturnBatch ----------------------------
(* The ready events of one job with a concurrency limit. A consumer reads a    *)
(* PgQue batch, claims what the limit admits, parks in a second transaction    *)
(* the runs the job cannot take, returns what it merely did not pick, and then *)
(* finishes the batch. A freed slot, a raised limit or a resumed job releases  *)
(* parked runs by sending their events again, in the transaction that made the *)
(* room.                                                                       *)

EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
  Runs,
  SharedKey,           \* runs of one concurrency key; every other run has none
  Limit,               \* jobs.max_concurrency at the start
  KeyLimit,            \* jobs.max_concurrency_per_key, 0 for none
  MaxRaises,           \* times the limit is raised
  MaxPauses,           \* times the job is paused
  MaxCancels,          \* queued runs an operator cancels
  MaxRetries,          \* deliveries before an event goes to the dead letter table
  MaxFaults,           \* consumer crashes and failed returns
  ReturnBeforeAck,     \* FALSE: the batch is finished before its events go back
  ReturnSkipsExisting, \* FALSE: a repeated return adds a second retry row
  ReleaseOnFree,       \* FALSE: making room releases no parked run
  ParkUnderLock,       \* FALSE: a run is parked from a count read in an earlier step
  ReserveReleased,     \* FALSE: a release ignores runs released and not yet claimed
  Sweep                \* TRUE: the reconciler also releases into free room

VARIABLES
  status,   \* runs.state of each run
  park,     \* the run_parked row of each run: none, parked, or released
  queued,   \* runs with an event waiting for the next tick
  batch,    \* runs with an event in the unfinished batch
  retry,    \* retry_queue rows of each run
  tries,    \* how often each run's event was redelivered
  phase,    \* the consumer: idle, read, took, tookNone, deciding, passed, or done
  deciding, \* runs a park without the park lock still has to write
  limit,
  paused,
  raises, pauses, cancels, faults,
  failed,   \* the return of the batch in hand failed
  dropped   \* runs whose event vanished with a finished batch for no known reason

vars == <<status, park, queued, batch, retry, tries, phase, deciding, limit, paused,
          raises, pauses, cancels, faults, failed, dropped>>

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
Real(s) == CASE s = "done" -> {"completed", "failed", "dead_letter"} [] OTHER -> {s}
RunMovesLegal == [][\A r \in Runs : LiftedStep(Real(status[r]), Real(status'[r]))]_vars

TypeOK ==
  /\ status \in [Runs -> {"queued", "running", "done", "canceled"}]
  /\ park \in [Runs -> {"none", "parked", "released"}]
  /\ queued \subseteq Runs /\ batch \subseteq Runs /\ dropped \subseteq Runs
  /\ deciding \subseteq Runs
  /\ retry \in [Runs -> 0..2]
  /\ tries \in [Runs -> 0..MaxRetries]
  /\ phase \in {"idle", "read", "took", "tookNone", "deciding", "passed", "done"}
  /\ limit \in Limit..(Limit + MaxRaises)
  /\ paused \in BOOLEAN /\ failed \in BOOLEAN

Init ==
  /\ status = [r \in Runs |-> "queued"]
  /\ park = [r \in Runs |-> "none"]
  /\ queued = Runs /\ batch = {} /\ dropped = {} /\ deciding = {}
  /\ retry = [r \in Runs |-> 0]
  /\ tries = [r \in Runs |-> 0]
  /\ phase = "idle" /\ limit = Limit /\ paused = FALSE
  /\ raises = 0 /\ pauses = 0 /\ cancels = 0 /\ faults = 0 /\ failed = FALSE

Active(s) == {r \in Runs : s[r] = "running"}

KeyFull(s, r) ==
  /\ KeyLimit > 0 /\ r \in SharedKey
  /\ Cardinality(Active(s) \cap SharedKey) >= KeyLimit

(* The job cannot take r, whoever asks. *)
Blocked(s, isPaused, cap, r) ==
  isPaused \/ Cardinality(Active(s)) >= cap \/ KeyFull(s, r)

Released == {r \in Runs : status[r] = "queued" /\ park[r] = "released"}

(* queue_release_parked, under the job's park lock: s, isPaused and cap are    *)
(* what the releasing transaction leaves behind. It sends as many parked runs  *)
(* as there is room for, less those released and not yet claimed.              *)
Room(s, cap) ==
  LET taken == Cardinality(Active(s)) + (IF ReserveReleased THEN Cardinality(Released) ELSE 0)
  IN IF cap > taken THEN cap - taken ELSE 0

KeyRoom(s) ==
  LET taken == Cardinality(Active(s) \cap SharedKey)
                 + (IF ReserveReleased THEN Cardinality(Released \cap SharedKey) ELSE 0)
  IN IF KeyLimit > taken THEN KeyLimit - taken ELSE 0

Fits(s, cap, set) ==
  /\ Cardinality(set) <= Room(s, cap)
  /\ KeyLimit > 0 => Cardinality(set \cap SharedKey) <= KeyRoom(s)

Parked == {r \in Runs : status[r] = "queued" /\ park[r] = "parked"}

Choices(s, isPaused, cap) ==
  IF isPaused THEN {{}}
  ELSE {set \in SUBSET Parked :
          /\ Fits(s, cap, set)
          /\ \A r \in Parked \ set : ~Fits(s, cap, set \cup {r})}

Send(set) ==
  /\ park' = [r \in Runs |-> IF r \in set THEN "released" ELSE park[r]]
  /\ queued' = queued \cup set
  /\ tries' = [r \in Runs |-> IF r \in set THEN 0 ELSE tries[r]]

(* An unfinished batch is read again; otherwise a tick makes a new one. Events *)
(* of runs that left the queue are stale and fall out.                         *)
Read ==
  /\ phase = "idle"
  /\ batch # {} \/ queued # {}
  /\ batch' = {r \in (IF batch # {} THEN batch ELSE queued) : status[r] = "queued"}
  /\ queued' = IF batch # {} THEN queued ELSE {}
  /\ phase' = IF batch' = {} THEN "idle" ELSE "read"
  /\ failed' = FALSE
  /\ UNCHANGED <<status, park, retry, tries, deciding, limit, paused, raises,
                 pauses, cancels, faults, dropped>>

(* The claim transaction: claim at most one run the job can take. *)
Transact(claim) ==
  /\ phase = "read"
  /\ claim # {} => \A r \in claim :
       status[r] = "queued" /\ ~Blocked(status, paused, limit, r)
  /\ status' = [r \in Runs |-> IF r \in claim THEN "running" ELSE status[r]]
  /\ park' = [r \in Runs |-> IF r \in claim THEN "none" ELSE park[r]]
  /\ phase' = IF claim = {} THEN "tookNone" ELSE "took"
  /\ UNCHANGED <<queued, batch, retry, tries, deciding, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

ClaimOne(r) == r \in batch /\ Transact({r})
ClaimNone == Transact({})

Claimed == phase \in {"took", "tookNone"}

StillQueued == {r \in batch : status[r] = "queued"}

(* A claim that took nothing returns what is left of the batch. One that took  *)
(* a run keeps the batch while it holds events to claim.                       *)
After(left) ==
  IF phase = "tookNone" THEN "passed" ELSE IF left = {} THEN "done" ELSE "idle"

(* The park transaction: under the park lock it counts again and parks the     *)
(* runs of the batch the job cannot take. A run merely not picked stays.       *)
Park ==
  /\ Claimed
  /\ LET blocked == {r \in StillQueued : Blocked(status, paused, limit, r)}
     IN IF ParkUnderLock
        THEN /\ park' = [r \in Runs |-> IF r \in blocked THEN "parked" ELSE park[r]]
             /\ phase' = After(StillQueued \ blocked)
             /\ deciding' = {}
        ELSE /\ deciding' = blocked
             /\ phase' = "deciding"
             /\ UNCHANGED park
  /\ UNCHANGED <<status, queued, batch, retry, tries, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

(* The park transaction fails: the claim stands and nothing is parked. *)
ParkFails ==
  /\ Claimed /\ faults < MaxFaults /\ StillQueued # {}
  /\ phase' = After(StillQueued)
  /\ faults' = faults + 1
  /\ UNCHANGED <<status, park, queued, batch, retry, tries, deciding, limit, paused,
                 raises, pauses, cancels, failed, dropped>>

(* Without the lock the park is written after the count was read. *)
WritePark ==
  /\ phase = "deciding"
  /\ park' = [r \in Runs |-> IF r \in deciding /\ status[r] = "queued" THEN "parked" ELSE park[r]]
  /\ deciding' = {}
  /\ phase' = "passed"
  /\ UNCHANGED <<status, queued, batch, retry, tries, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

(* The events of the batch that are neither claimed nor parked. *)
Unparked == {r \in batch : status[r] = "queued" /\ park[r] # "parked"}

(* pgque.nack_many, for the events of a batch that yields no claim. *)
Return ==
  /\ phase = "passed" /\ ReturnBeforeAck
  /\ retry' = [r \in Runs |->
                 IF r \in Unparked /\ tries[r] < MaxRetries
                 THEN IF ReturnSkipsExisting \/ retry[r] = 0 THEN 1 ELSE 2
                 ELSE retry[r]]
  /\ phase' = "done"
  /\ UNCHANGED <<status, park, queued, batch, tries, deciding, limit, paused, raises,
                 pauses, cancels, faults, failed, dropped>>

(* The statement fails: it is logged and the batch is still finished. *)
ReturnFails ==
  /\ phase = "passed" /\ ReturnBeforeAck /\ faults < MaxFaults /\ Unparked # {}
  /\ failed' = TRUE
  /\ faults' = faults + 1
  /\ phase' = "done"
  /\ UNCHANGED <<status, park, queued, batch, retry, tries, deciding, limit, paused,
                 raises, pauses, cancels, dropped>>

Ack ==
  /\ IF ReturnBeforeAck THEN phase = "done" ELSE phase \in {"done", "passed"}
  /\ dropped' = dropped \cup
       {r \in Unparked : retry[r] = 0 /\ tries[r] < MaxRetries /\ r \notin queued /\ ~failed}
  /\ batch' = {}
  /\ phase' = "idle"
  /\ UNCHANGED <<status, park, queued, retry, tries, deciding, limit, paused, raises,
                 pauses, cancels, faults, failed>>

(* The process dies. A transaction that did not commit left nothing behind. *)
Crash ==
  /\ phase # "idle" /\ faults < MaxFaults
  /\ phase' = "idle"
  /\ deciding' = {}
  /\ faults' = faults + 1
  /\ UNCHANGED <<status, park, queued, batch, retry, tries, limit, paused, raises,
                 pauses, cancels, failed, dropped>>

(* maint_retry_events. *)
Redeliver(r) ==
  /\ retry[r] > 0
  /\ retry' = [retry EXCEPT ![r] = @ - 1]
  /\ queued' = queued \cup {r}
  /\ tries' = [tries EXCEPT ![r] = IF @ < MaxRetries THEN @ + 1 ELSE @]
  /\ UNCHANGED <<status, park, batch, phase, deciding, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

(* A run ends. The trigger on run_slots releases in the same transaction. *)
Finish(r) ==
  /\ status[r] = "running"
  /\ LET after == [status EXCEPT ![r] = "done"]
     IN /\ status' = after
        /\ IF ReleaseOnFree
           THEN \E set \in Choices(after, paused, limit) : Send(set)
           ELSE UNCHANGED <<park, queued, tries>>
  /\ UNCHANGED <<batch, retry, phase, deciding, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

RaiseLimit ==
  /\ raises < MaxRaises
  /\ raises' = raises + 1
  /\ limit' = limit + 1
  /\ IF ReleaseOnFree
     THEN \E set \in Choices(status, paused, limit + 1) : Send(set)
     ELSE UNCHANGED <<park, queued, tries>>
  /\ UNCHANGED <<status, batch, retry, phase, deciding, paused, pauses, cancels,
                 faults, failed, dropped>>

Pause ==
  /\ ~paused /\ pauses < MaxPauses
  /\ pauses' = pauses + 1
  /\ paused' = TRUE
  /\ UNCHANGED <<status, park, queued, batch, retry, tries, phase, deciding, limit,
                 raises, cancels, faults, failed, dropped>>

Resume ==
  /\ paused
  /\ paused' = FALSE
  /\ IF ReleaseOnFree
     THEN \E set \in Choices(status, FALSE, limit) : Send(set)
     ELSE UNCHANGED <<park, queued, tries>>
  /\ UNCHANGED <<status, batch, retry, phase, deciding, limit, raises, pauses,
                 cancels, faults, failed, dropped>>

(* A queued run is canceled. It frees no slot, so nothing is released. *)
Cancel(r) ==
  /\ status[r] = "queued" /\ cancels < MaxCancels
  /\ cancels' = cancels + 1
  /\ status' = [status EXCEPT ![r] = "canceled"]
  /\ UNCHANGED <<park, queued, batch, retry, tries, phase, deciding, limit, paused,
                 raises, pauses, faults, failed, dropped>>

(* ReconcileReadyRuns releases into room that no release saw. *)
SweepParked ==
  /\ Sweep
  /\ \E set \in Choices(status, paused, limit) : set # {} /\ Send(set)
  /\ UNCHANGED <<status, batch, retry, phase, deciding, limit, paused, raises, pauses,
                 cancels, faults, failed, dropped>>

(* ReconcileReadyRuns sends a queued run that has no live event again. It skips *)
(* parked runs.                                                                *)
Reconcile(r) ==
  /\ status[r] = "queued" /\ park[r] # "parked"
  /\ r \notin queued /\ r \notin batch /\ retry[r] = 0
  /\ queued' = queued \cup {r}
  /\ tries' = [tries EXCEPT ![r] = 0]
  /\ UNCHANGED <<status, park, batch, retry, phase, deciding, limit, paused, raises,
                 pauses, cancels, faults, failed, dropped>>

Next ==
  \/ Read \/ ClaimNone \/ Park \/ ParkFails \/ WritePark \/ Return \/ ReturnFails \/ Ack \/ Crash
  \/ RaiseLimit \/ Pause \/ Resume \/ SweepParked
  \/ \E r \in Runs :
       ClaimOne(r) \/ Redeliver(r) \/ Finish(r) \/ Cancel(r) \/ Reconcile(r)

Fairness ==
  /\ WF_vars(Read) /\ WF_vars(ClaimNone \/ \E r \in Runs : ClaimOne(r))
  /\ WF_vars(Park) /\ WF_vars(WritePark) /\ WF_vars(Return) /\ WF_vars(Ack)
  /\ WF_vars(Resume) /\ WF_vars(SweepParked)
  /\ \A r \in Runs :
       /\ SF_vars(ClaimOne(r)) /\ WF_vars(Redeliver(r))
       /\ WF_vars(Finish(r)) /\ WF_vars(Reconcile(r))

Spec == Init /\ [][Next]_vars /\ Fairness

(* A finished batch loses no event unless its return failed. *)
NoEventDropped == dropped = {}
(* Reading a batch again does not multiply its events. *)
OneRetryRow == \A r \in Runs : retry[r] <= 1
(* The job never runs more than its limits allow. *)
LimitHeld ==
  /\ Cardinality(Active(status)) <= limit
  /\ KeyLimit > 0 => Cardinality(Active(status) \cap SharedKey) <= KeyLimit
(* Releases never put two runs in one slot. *)
NoDoubleRelease ==
  /\ Cardinality(Released) <= limit
  /\ KeyLimit > 0 => Cardinality(Released \cap SharedKey) <= KeyLimit
(* No run is left parked, or queued without an event, forever. *)
EveryRunEnds == <>(\A r \in Runs : status[r] \in {"done", "canceled"})
=============================================================================
