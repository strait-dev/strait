------------------------------ MODULE Triggers ------------------------------
(***************************************************************************)
(* Three parts of the trigger path, checked one at a time (constant Part): *)
(*                                                                         *)
(*   "keys"     concurrent triggers that carry one idempotency key        *)
(*   "debounce" a burst of triggers against the debounce poller           *)
(*   "events"   an event source delivering one event, more than once      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Part,
  \* keys
  Callers, RowLock, SweepKeepsLive,
  \* debounce
  Pollers, MaxTriggers, FireInOneTx,
  \* events
  Deliveries, Subscriptions, Dedupe, KeyOutlivesDedupe

NONE == 0

VARIABLES
  \* keys
  runs,      \* sequence of [done, old]: every run created with the key
  keyRow,    \* committed trigger_keys row: index into runs, or NONE
  keyLock,   \* transaction holding the row, or NONE
  pc,        \* per caller
  seen,      \* per caller: the row it read
  \* debounce
  slot,      \* debounce_pending row [id, ver, due], or id NONE
  slotLock,  \* poller holding the row, or NONE
  accepted,  \* triggers accepted so far; also the newest payload
  nextSlot,  \* ids handed to new rows
  fired,     \* sequence of [id, ver]: the debounce runs
  ppc,       \* per poller
  claim,     \* per poller: the row it read
  \* events
  stored,    \* set of [id, open]: committed events; open while it dedupes
  evLock,    \* delivery holding the dedupe key, or NONE
  dpc,       \* per delivery
  ev,        \* per delivery: the event id it dispatches
  pending,   \* per delivery: subscriptions it started and has not committed
  eventRuns, \* set of [event, sub, delivery]: committed runs
  keyAged    \* set of <<event, sub>> whose trigger key has expired

keyVars == <<runs, keyRow, keyLock, pc, seen>>
debounceVars == <<slot, slotLock, accepted, nextSlot, fired, ppc, claim>>
eventVars == <<stored, evLock, dpc, ev, pending, eventRuns, keyAged>>
vars == <<keyVars, debounceVars, eventVars>>

NoSlot == [id |-> NONE, ver |-> 0, due |-> FALSE]

Init ==
  /\ runs = <<>>
  /\ keyRow = NONE
  /\ keyLock = NONE
  /\ pc = [c \in Callers |-> "start"]
  /\ seen = [c \in Callers |-> NONE]
  /\ slot = NoSlot
  /\ slotLock = NONE
  /\ accepted = 0
  /\ nextSlot = 1
  /\ fired = <<>>
  /\ ppc = [p \in Pollers |-> "idle"]
  /\ claim = [p \in Pollers |-> NoSlot]
  /\ stored = {}
  /\ evLock = NONE
  /\ dpc = [d \in Deliveries |-> "unsent"]
  /\ ev = [d \in Deliveries |-> NONE]
  /\ pending = [d \in Deliveries |-> {}]
  /\ eventRuns = {}
  /\ keyAged = {}

-----------------------------------------------------------------------------
(* keys: queue.PostgresRunWriter claims the trigger_keys row and inserts the *)
(* run in one transaction.                                                  *)

Live(r) == ~runs[r].done \/ ~runs[r].old

Held(row) == row # NONE /\ Live(row)

\* store.ClaimTriggerKey: INSERT ... ON CONFLICT DO UPDATE locks the row and
\* waits for a transaction that is still writing it.
LockKey(c) ==
  /\ pc[c] = "start"
  /\ IF RowLock
       THEN /\ keyLock = NONE
            /\ keyLock' = c
       ELSE UNCHANGED keyLock
  /\ seen' = [seen EXCEPT ![c] = keyRow]
  /\ pc' = [pc EXCEPT ![c] = "locked"]
  /\ UNCHANGED <<runs, keyRow>>

Release(c) == IF keyLock = c THEN keyLock' = NONE ELSE UNCHANGED keyLock

\* The key holds a run: the caller gets that run back. Otherwise it writes one.
Decide(c) ==
  /\ pc[c] = "locked"
  /\ LET row == IF RowLock THEN keyRow ELSE seen[c] IN
       IF Held(row)
         THEN /\ pc' = [pc EXCEPT ![c] = "done"]
              /\ Release(c)
         ELSE /\ pc' = [pc EXCEPT ![c] = "writing"]
              /\ UNCHANGED keyLock
  /\ UNCHANGED <<runs, keyRow, seen>>

CommitKey(c) ==
  /\ pc[c] = "writing"
  /\ runs' = Append(runs, [done |-> FALSE, old |-> FALSE])
  /\ keyRow' = Len(runs) + 1
  /\ Release(c)
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED seen

\* A failure or a killed process: the transaction takes the key row with it.
RollbackKey(c) ==
  /\ pc[c] \in {"locked", "writing"}
  /\ Release(c)
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<runs, keyRow, seen>>

FinishRun(r) ==
  /\ ~runs[r].done
  /\ runs' = [runs EXCEPT ![r].done = TRUE]
  /\ UNCHANGED <<keyRow, keyLock, pc, seen>>

\* The 24 hour window of the run's key passes.
AgeRun(r) ==
  /\ ~runs[r].old
  /\ runs' = [runs EXCEPT ![r].old = TRUE]
  /\ UNCHANGED <<keyRow, keyLock, pc, seen>>

\* store.DeleteExpiredIdempotencyEntries.
SweepKey ==
  /\ keyRow # NONE
  /\ keyLock = NONE
  /\ runs[keyRow].old
  /\ SweepKeepsLive => runs[keyRow].done
  /\ keyRow' = NONE
  /\ UNCHANGED <<runs, keyLock, pc, seen>>

KeyNext ==
  \/ \E c \in Callers : LockKey(c) \/ Decide(c) \/ CommitKey(c) \/ RollbackKey(c)
  \/ \E r \in 1..Len(runs) : FinishRun(r) \/ AgeRun(r)
  \/ SweepKey

-----------------------------------------------------------------------------
(* debounce: store.UpsertDebouncePending against scheduler.DebouncePoller.  *)

\* A trigger replaces the pending payload and starts the quiet period again.
\* The row lock of a firing poller makes the upsert wait; after that commit the
\* row is gone and the upsert inserts a new one.
Upsert ==
  /\ accepted < MaxTriggers
  /\ FireInOneTx => slotLock = NONE
  /\ accepted' = accepted + 1
  /\ IF slot.id = NONE
       THEN /\ slot' = [id |-> nextSlot, ver |-> accepted + 1, due |-> FALSE]
            /\ nextSlot' = nextSlot + 1
       ELSE /\ slot' = [slot EXCEPT !.ver = accepted + 1, !.due = FALSE]
            /\ UNCHANGED nextSlot
  /\ UNCHANGED <<slotLock, fired, ppc, claim>>

Quiet ==
  /\ slot.id # NONE
  /\ ~slot.due
  /\ slot' = [slot EXCEPT !.due = TRUE]
  /\ UNCHANGED <<slotLock, accepted, nextSlot, fired, ppc, claim>>

\* store.ClaimDueDebouncePending (one transaction), or the plain read of a due
\* row (two transactions).
ClaimSlot(p) ==
  /\ ppc[p] = "idle"
  /\ slot.id # NONE
  /\ slot.due
  /\ IF FireInOneTx
       THEN /\ slotLock = NONE
            /\ slotLock' = p
       ELSE UNCHANGED slotLock
  /\ claim' = [claim EXCEPT ![p] = slot]
  /\ ppc' = [ppc EXCEPT ![p] = "claimed"]
  /\ UNCHANGED <<slot, accepted, nextSlot, fired>>

RunExists(id) == \E i \in 1..Len(fired) : fired[i].id = id

Run(c) == [id |-> c.id, ver |-> c.ver]

\* One transaction: the run is inserted and the row deleted together.
FireAtomically(p) ==
  /\ FireInOneTx
  /\ ppc[p] = "claimed"
  /\ fired' = Append(fired, Run(claim[p]))
  /\ slot' = NoSlot
  /\ slotLock' = NONE
  /\ ppc' = [ppc EXCEPT ![p] = "idle"]
  /\ UNCHANGED <<accepted, nextSlot, claim>>

\* Two transactions: the run first. Its id is the row id, so a row that was
\* fired once finds its run and inserts nothing.
InsertRun(p) ==
  /\ ~FireInOneTx
  /\ ppc[p] = "claimed"
  /\ fired' = IF RunExists(claim[p].id) THEN fired ELSE Append(fired, Run(claim[p]))
  /\ ppc' = [ppc EXCEPT ![p] = "inserted"]
  /\ UNCHANGED <<slot, slotLock, accepted, nextSlot, claim>>

CompleteSlot(p) ==
  /\ ~FireInOneTx
  /\ ppc[p] = "inserted"
  /\ slot' = IF slot.id = claim[p].id /\ slot.ver = claim[p].ver THEN NoSlot ELSE slot
  /\ ppc' = [ppc EXCEPT ![p] = "idle"]
  /\ UNCHANGED <<slotLock, accepted, nextSlot, fired, claim>>

CrashPoller(p) ==
  /\ ppc[p] # "idle"
  /\ ppc' = [ppc EXCEPT ![p] = "idle"]
  /\ slotLock' = IF slotLock = p THEN NONE ELSE slotLock
  /\ UNCHANGED <<slot, accepted, nextSlot, fired, claim>>

PollerStep(p) == ClaimSlot(p) \/ FireAtomically(p) \/ InsertRun(p) \/ CompleteSlot(p)

DebounceNext ==
  \/ Upsert
  \/ Quiet
  \/ \E p \in Pollers : PollerStep(p) \/ CrashPoller(p)

-----------------------------------------------------------------------------
(* events: api.handleDispatchEvent. A delivery stores the event once per    *)
(* dedupe key and starts one run per subscription, all in the request's     *)
(* transaction, with one savepoint per subscription.                        *)

OpenEvents == {e \in stored : e.open}

\* store.AcceptEvent: while one delivery holds the dedupe key, another with the
\* same key is refused and sent again, so it acts only once the key is free.
AcceptEvent(d) ==
  /\ dpc[d] = "unsent"
  /\ IF Dedupe
       THEN /\ evLock = NONE
            /\ evLock' = d
            /\ ev' = [ev EXCEPT ![d] =
                       IF OpenEvents # {}
                         THEN (CHOOSE e \in OpenEvents : TRUE).id
                         ELSE d]
       ELSE /\ ev' = [ev EXCEPT ![d] = d]
            /\ UNCHANGED evLock
  /\ dpc' = [dpc EXCEPT ![d] = "dispatching"]
  /\ UNCHANGED <<stored, pending, eventRuns, keyAged>>

\* The key event:<event_id>:<subscription_id> holds a run until it expires.
HasLiveKey(e, s) ==
  /\ \E r \in eventRuns : r.event = e /\ r.sub = s
  /\ <<e, s>> \notin keyAged

\* One subscription: claim the key and insert the run, or find it taken. A
\* failed one rolls its savepoint back, which is the same as not taking this
\* step before the commit.
StartRun(d, s) ==
  /\ dpc[d] = "dispatching"
  /\ s \notin pending[d]
  /\ ~HasLiveKey(ev[d], s)
  /\ pending' = [pending EXCEPT ![d] = @ \cup {s}]
  /\ UNCHANGED <<stored, evLock, dpc, ev, eventRuns, keyAged>>

CommitDelivery(d) ==
  /\ dpc[d] = "dispatching"
  /\ stored' = IF \E e \in stored : e.id = ev[d]
                 THEN stored
                 ELSE stored \cup {[id |-> ev[d], open |-> TRUE]}
  /\ eventRuns' = eventRuns \cup {[event |-> ev[d], sub |-> s, delivery |-> d] : s \in pending[d]}
  /\ evLock' = IF evLock = d THEN NONE ELSE evLock
  /\ dpc' = [dpc EXCEPT ![d] = "done"]
  /\ UNCHANGED <<ev, pending, keyAged>>

\* A killed process or a failed commit: nothing is kept. A subscription that
\* fails does not abort the delivery; CommitDelivery then commits without it.
AbortDelivery(d) ==
  /\ dpc[d] = "dispatching"
  /\ pending' = [pending EXCEPT ![d] = {}]
  /\ evLock' = IF evLock = d THEN NONE ELSE evLock
  /\ dpc' = [dpc EXCEPT ![d] = "done"]
  /\ UNCHANGED <<stored, ev, eventRuns, keyAged>>

\* The dedupe window of a stored event passes.
CloseDedupe(e) ==
  /\ e.open
  /\ evLock = NONE
  /\ stored' = (stored \ {e}) \cup {[e EXCEPT !.open = FALSE]}
  /\ UNCHANGED <<evLock, dpc, ev, pending, eventRuns, keyAged>>

\* A trigger key expires. Its 24 hours start when the run is created, after the
\* event was received, so it cannot end before the event's own window.
AgeEventKey(e, s) ==
  /\ <<e, s>> \notin keyAged
  /\ \E r \in eventRuns : r.event = e /\ r.sub = s
  /\ KeyOutlivesDedupe => ~\E x \in OpenEvents : x.id = e
  /\ keyAged' = keyAged \cup {<<e, s>>}
  /\ UNCHANGED <<stored, evLock, dpc, ev, pending, eventRuns>>

EventNext ==
  \/ \E d \in Deliveries : AcceptEvent(d) \/ CommitDelivery(d) \/ AbortDelivery(d)
  \/ \E d \in Deliveries, s \in Subscriptions : StartRun(d, s)
  \/ \E e \in stored : CloseDedupe(e)
  \/ \E d \in Deliveries, s \in Subscriptions : AgeEventKey(d, s)

-----------------------------------------------------------------------------

Next ==
  \/ /\ Part = "keys"
     /\ KeyNext
     /\ UNCHANGED <<debounceVars, eventVars>>
  \/ /\ Part = "debounce"
     /\ DebounceNext
     /\ UNCHANGED <<keyVars, eventVars>>
  \/ /\ Part = "events"
     /\ EventNext
     /\ UNCHANGED <<keyVars, debounceVars>>

\* A poller can crash any number of times, but not at every attempt: each of its
\* steps happens if it stays possible again and again.
Debouncing(step) == Part = "debounce" /\ step /\ UNCHANGED <<keyVars, eventVars>>

Fairness ==
  /\ WF_vars(Debouncing(Quiet))
  /\ \A p \in Pollers :
       /\ SF_vars(Debouncing(ClaimSlot(p)))
       /\ SF_vars(Debouncing(FireAtomically(p)))
       /\ SF_vars(Debouncing(InsertRun(p)))
       /\ SF_vars(Debouncing(CompleteSlot(p)))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------

TypeOK ==
  /\ keyRow \in 0..Len(runs)
  /\ keyLock \in Callers \cup {NONE}
  /\ pc \in [Callers -> {"start", "locked", "writing", "done"}]
  /\ accepted \in 0..MaxTriggers
  /\ slotLock \in Pollers \cup {NONE}
  /\ ppc \in [Pollers -> {"idle", "claimed", "inserted"}]
  /\ dpc \in [Deliveries -> {"unsent", "dispatching", "done"}]
  /\ evLock \in Deliveries \cup {NONE}

\* One key, one run: no two runs of one key are ever live together.
OneRunPerKey == Cardinality({r \in 1..Len(runs) : Live(r)}) <= 1

\* A live run is the one its key points at, so a repeat finds it.
LiveRunHoldsKey == \A r \in 1..Len(runs) : Live(r) => keyRow = r

\* A debounced burst starts one run: every accepted trigger is carried by a
\* run or still pending.
NoTriggerLost ==
  \A v \in 1..accepted :
    \/ \E i \in 1..Len(fired) : fired[i].ver >= v
    \/ slot.id # NONE /\ slot.ver >= v

OneRunPerBurst == \A i, j \in 1..Len(fired) : i < j => fired[i].ver < fired[j].ver

\* A run starts only after the quiet period of the payload it carries, and
\* carries the newest one.
FiresAfterQuiet ==
  [][Len(fired') > Len(fired) =>
       /\ slot.id # NONE
       /\ slot.due
       /\ fired'[Len(fired')].ver = slot.ver]_vars

BurstEventuallyFires ==
  (Part = "debounce" /\ accepted = MaxTriggers) ~> (slot.id = NONE)

\* An event matched by a subscription starts its run once: one run per stored
\* event and subscription, and one per subscription while the sender's dedupe
\* key is honored.
OneRunPerEventAndSubscription ==
  \A x, y \in eventRuns : x.event = y.event /\ x.sub = y.sub => x = y

OneRunPerDedupeWindow ==
  \A x, y \in eventRuns :
    (x.sub = y.sub /\ x # y) =>
      \/ ~\E e \in OpenEvents : e.id = x.event
      \/ ~\E e \in OpenEvents : e.id = y.event
=============================================================================
