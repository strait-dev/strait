--------------------------- MODULE ScheduleLocks ---------------------------
(* The transactions that can hold a schedule, the admission lock of its      *)
(* project, or a row between the two, and the order each takes its locks in. *)
(* One project with one target and one schedule: rows of one table are       *)
(* locked by id everywhere, so one row stands for all of them. A             *)
(* transaction holds every lock until it ends. No state may be a deadlock.   *)
(* See README.md for the code each transaction stands for.                   *)
EXTENDS Naturals, Sequences

CONSTANTS
    Running,          \* the transactions that meet
    BatchAdmitsFirst  \* a batch takes the admission locks before the rows

VARIABLES
    step   \* how many locks each transaction took; Len + 1 once it ended

X(l) == <<l, "exclusive">>
S(l) == <<l, "share">>

\* The one order: admission, settings, target, schedule.
Plan(tx) ==
    CASE tx \in {"batch", "oldbatch"} ->
             IF BatchAdmitsFirst THEN <<X("admission"), X("schedule")>>
                                 ELSE <<X("schedule"), X("admission")>>
      [] tx = "skipfire"   -> <<X("admission"), S("target"), S("schedule")>>
      [] tx = "openfire"   -> <<S("target"), S("schedule")>>
      [] tx = "trigger"    -> <<X("admission"), X("settings"), X("target")>>
      [] tx = "edit"       -> <<X("target"), X("schedule")>>
      [] tx = "settings"   -> <<X("settings"), X("schedule")>>

Ended(tx) == step[tx] = Len(Plan(tx)) + 1

Holds(tx, l, mode) ==
    /\ ~Ended(tx)
    /\ \E n \in 1..step[tx] : Plan(tx)[n] = <<l, mode>>

Free(tx, want) ==
    \A other \in Running \ {tx} :
        /\ ~Holds(other, want[1], "exclusive")
        /\ want[2] = "exclusive" => ~Holds(other, want[1], "share")

Init == step = [tx \in Running |-> 0]

Take(tx) ==
    /\ step[tx] < Len(Plan(tx))
    /\ Free(tx, Plan(tx)[step[tx] + 1])
    /\ step' = [step EXCEPT ![tx] = @ + 1]

End(tx) ==
    /\ step[tx] = Len(Plan(tx))
    /\ step' = [step EXCEPT ![tx] = @ + 1]

AllEnded == \A tx \in Running : Ended(tx)

Next ==
    \/ \E tx \in Running : Take(tx) \/ End(tx)
    \/ AllEnded /\ UNCHANGED step

Spec == Init /\ [][Next]_step

TypeOK == \A tx \in Running : step[tx] \in 0..(Len(Plan(tx)) + 1)

\* Two transactions never hold one lock against each other.
Exclusive ==
    \A a, b \in Running : \A l \in {"admission", "settings", "target", "schedule"} :
        (a # b /\ Holds(a, l, "exclusive"))
            => ~Holds(b, l, "exclusive") /\ ~Holds(b, l, "share")
=============================================================================
