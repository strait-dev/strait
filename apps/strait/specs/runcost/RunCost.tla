------------------------------ MODULE RunCost ------------------------------
(* The flat cost of one finished run. The process that saves the result       *)
(* writes the cost in the background; it can be killed at any step.           *)

EXTENDS Integers

CONSTANTS
    OwedWithResult,     \* the owed row commits with the result
    SettleWithResult,   \* the ledger row commits with the result, where no budget applies
    SweepAsksRedis,     \* the sweep skips a run whose Redis claim is held
    LedgerKey           \* the ledger refuses a second row of the same run

VARIABLES
    saved,      \* the run's result is committed
    owed,       \* the run's row in run_cost_owed exists
    ledger,     \* rows of this run's cost in billing_cost_events
    claim,      \* the Redis claim strait:cost_recorded:<run>
    writer      \* the background write: idle, claimed, done or dead

vars == <<saved, owed, ledger, claim, writer>>

TypeOK ==
    /\ saved \in BOOLEAN
    /\ owed \in BOOLEAN
    /\ ledger \in 0..2
    /\ claim \in BOOLEAN
    /\ writer \in {"idle", "claimed", "done", "dead"}

Init ==
    /\ saved = FALSE
    /\ owed = FALSE
    /\ ledger = 0
    /\ claim = FALSE
    /\ writer = "idle"

(* The statement that moves the run to its final state. A run no budget      *)
(* applies to has its ledger row written by the same statement, under the     *)
(* key the writer uses, and owes nothing.                                     *)
SaveResult ==
    /\ ~saved
    /\ writer # "dead"
    /\ saved' = TRUE
    /\ owed' = (OwedWithResult /\ ~SettleWithResult)
    /\ ledger' = IF SettleWithResult THEN 1 ELSE ledger
    /\ UNCHANGED <<claim, writer>>

(* The owed row written on its own after the result, when it is not part of   *)
(* the same statement.                                                        *)
MarkOwed ==
    /\ ~OwedWithResult
    /\ saved
    /\ writer = "idle"
    /\ ~owed
    /\ ledger = 0
    /\ owed' = TRUE
    /\ UNCHANGED <<saved, ledger, claim, writer>>

(* One transaction: the ledger row, and the owed row removed. *)
Record ==
    /\ ledger' = IF LedgerKey /\ ledger > 0 THEN ledger
                 ELSE IF ledger < 2 THEN ledger + 1 ELSE ledger
    /\ owed' = FALSE

Claim ==
    /\ saved
    /\ writer = "idle"
    /\ IF claim
       THEN writer' = "done" /\ UNCHANGED claim
       ELSE writer' = "claimed" /\ claim' = TRUE
    /\ UNCHANGED <<saved, owed, ledger>>

Write ==
    /\ writer = "claimed"
    /\ Record
    /\ writer' = "done"
    /\ UNCHANGED <<saved, claim>>

(* The database refuses the write, and the writer gives its claim back. *)
WriteFails ==
    /\ writer = "claimed"
    /\ claim' = FALSE
    /\ writer' = "done"
    /\ UNCHANGED <<saved, owed, ledger>>

Kill ==
    /\ writer \in {"idle", "claimed"}
    /\ writer' = "dead"
    /\ UNCHANGED <<saved, owed, ledger, claim>>

(* Any node, any number of times. *)
Sweep ==
    /\ owed
    /\ ~(SweepAsksRedis /\ claim)
    /\ Record
    /\ UNCHANGED <<saved, claim, writer>>

Next ==
    \/ SaveResult
    \/ MarkOwed
    \/ Claim
    \/ Write
    \/ WriteFails
    \/ Kill
    \/ Sweep

Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)

AtMostOnce == ledger <= 1

(* A saved result whose writer is gone still has its cost, or a row that says *)
(* it is owed.                                                                *)
NothingForgotten ==
    saved /\ writer \in {"done", "dead"} => owed \/ ledger > 0

EventuallyRecorded == saved ~> ledger > 0

=============================================================================
