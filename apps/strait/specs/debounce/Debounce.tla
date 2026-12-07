------------------------------ MODULE Debounce ------------------------------
(* One debounce key's pending row: triggers that replace it, the poller that
   fires it, and the sweep that drops it once its fire time is long past. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Triggers,   \* the triggers that arrive for the key
    Atomic,     \* the upsert is one INSERT ... ON CONFLICT DO UPDATE
    Recheck     \* the sweep's delete tests the fire time again

None == "none"
NoRow == [id |-> 0, holds |-> None, age |-> None]
NoClaim == [id |-> 0, holds |-> None]

VARIABLES
    row,        \* NoRow, or [id, holds, age]: age is "ahead", "due" or "stale"
    nextId,     \* ids of rows inserted so far
    arrived,    \* triggers that have started their upsert
    seen,       \* two-statement upsert: the row id each trigger conflicted with
    last,       \* the trigger accepted most recently
    claimed,    \* what the poller is firing and holds locked, or NoClaim
    fired,      \* triggers a run was started from
    dropped,    \* triggers the sweep dropped with a row long past its fire time
    picked,     \* sweep without a recheck: the row id it chose
    sweptFresh, \* the sweep removed a row that was not long past its fire time
    ran,        \* row ids a run was started for
    runless     \* a firing started no run because its row id already had one

vars == <<row, nextId, arrived, seen, last, claimed, fired, dropped, picked, sweptFresh,
          ran, runless>>

Init ==
    /\ row = NoRow
    /\ nextId = 0
    /\ arrived = {}
    /\ seen = [t \in Triggers |-> 0]
    /\ last = None
    /\ claimed = NoClaim
    /\ fired = {}
    /\ dropped = {}
    /\ picked = 0
    /\ sweptFresh = FALSE
    /\ ran = {}
    /\ runless = FALSE

Insert(t) ==
    /\ row' = [id |-> nextId + 1, holds |-> t, age |-> "ahead"]
    /\ nextId' = nextId + 1

Replace(t) ==
    /\ row' = [row EXCEPT !.holds = t, !.age = "ahead"]
    /\ UNCHANGED nextId

\* A write of the row the poller locked waits for the firing transaction to end.
Unlocked == claimed = NoClaim

\* store.UpsertDebouncePending: the insert, or the conflict it saw.
Arrive(t) ==
    /\ t \notin arrived
    /\ row = NoRow \/ ~Atomic \/ Unlocked
    /\ arrived' = arrived \cup {t}
    /\ IF row = NoRow
       THEN /\ Insert(t)
            /\ last' = t
            /\ UNCHANGED seen
       ELSE IF Atomic
            THEN /\ Replace(t)
                 /\ last' = t
                 /\ UNCHANGED seen
            ELSE /\ seen' = [seen EXCEPT ![t] = row.id]
                 /\ UNCHANGED <<row, nextId, last>>
    /\ UNCHANGED <<claimed, fired, dropped, picked, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

\* The update half of a two-statement upsert. A row deleted since the conflict
\* leaves nothing to update, and the statement's snapshot still answers success.
Update(t) ==
    /\ ~Atomic
    /\ seen[t] # 0
    /\ Unlocked
    /\ IF row # NoRow /\ row.id = seen[t]
       THEN Replace(t)
       ELSE UNCHANGED <<row, nextId>>
    /\ last' = t
    /\ seen' = [seen EXCEPT ![t] = 0]
    /\ UNCHANGED <<arrived, claimed, fired, dropped, picked, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

Age ==
    /\ row # NoRow
    /\ row.age # "stale"
    /\ row' = [row EXCEPT !.age = IF @ = "ahead" THEN "due" ELSE "stale"]
    /\ UNCHANGED <<nextId, arrived, seen, last, claimed, fired, dropped, picked, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

\* DebouncePoller: store.ClaimDueDebouncePendingInTx locks the due row.
Claim ==
    /\ claimed = NoClaim
    /\ row # NoRow
    /\ row.age # "ahead"
    /\ claimed' = [id |-> row.id, holds |-> row.holds]
    /\ UNCHANGED <<row, nextId, arrived, seen, last, fired, dropped, picked, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

\* DebouncePoller: the run and store.CompleteDebouncePendingInTx commit
\* together, so the row and its id are gone once the run exists.
Fire ==
    /\ claimed # NoClaim
    /\ fired' = fired \cup {claimed.holds}
    /\ row' = NoRow
    /\ runless' = (runless \/ claimed.id \in ran)
    /\ ran' = ran \cup {claimed.id}
    /\ claimed' = NoClaim
    /\ UNCHANGED <<nextId, arrived, seen, last, dropped, picked, sweptFresh>>

\* A firing that fails or whose process dies rolls back and releases the row.
Abort ==
    /\ claimed # NoClaim
    /\ claimed' = NoClaim
    /\ UNCHANGED <<row, nextId, arrived, seen, last, fired, dropped, picked, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

Remove ==
    /\ dropped' = dropped \cup {row.holds}
    /\ sweptFresh' = (sweptFresh \/ row.age # "stale")
    /\ row' = NoRow

\* store.SweepStaleBuffers: one delete that tests the fire time of the row it
\* locks.
Sweep ==
    /\ Recheck
    /\ Unlocked
    /\ row # NoRow
    /\ row.age = "stale"
    /\ Remove
    /\ UNCHANGED <<nextId, arrived, seen, last, claimed, fired, picked>>
    /\ UNCHANGED <<ran, runless>>

SweepPick ==
    /\ ~Recheck
    /\ picked = 0
    /\ row # NoRow
    /\ row.age = "stale"
    /\ picked' = row.id
    /\ UNCHANGED <<row, nextId, arrived, seen, last, claimed, fired, dropped, sweptFresh>>
    /\ UNCHANGED <<ran, runless>>

SweepDelete ==
    /\ ~Recheck
    /\ Unlocked
    /\ picked # 0
    /\ IF row # NoRow /\ row.id = picked
       THEN Remove
       ELSE UNCHANGED <<row, dropped, sweptFresh>>
    /\ picked' = 0
    /\ UNCHANGED <<nextId, arrived, seen, last, claimed, fired>>
    /\ UNCHANGED <<ran, runless>>

Next ==
    \/ \E t \in Triggers : Arrive(t) \/ Update(t)
    \/ Age
    \/ Claim
    \/ Fire
    \/ Abort
    \/ Sweep
    \/ SweepPick
    \/ SweepDelete

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ nextId \in 0..Cardinality(Triggers)
    /\ arrived \subseteq Triggers
    /\ fired \subseteq Triggers
    /\ dropped \subseteq Triggers
    /\ sweptFresh \in BOOLEAN

\* The newest accepted trigger is pending, has run, or was dropped for being
\* long past its fire time. Earlier ones were replaced, which debounce intends.
NewestTriggerKept ==
    last # None =>
        \/ row # NoRow /\ row.holds = last
        \/ last \in fired
        \/ last \in dropped

SweepsOnlyStaleRows == ~sweptFresh

\* newDebounceRun takes its run id from the row, so a row that outlived its run
\* could never start another one.
EveryFiringStartsARun == ~runless

=============================================================================
