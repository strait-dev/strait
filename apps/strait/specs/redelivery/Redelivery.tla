---------------------------- MODULE Redelivery ----------------------------
(* What a redelivery of one inbound event may do to the stored outcome of   *)
(* each target, when callers differ in what they may act on. One delivery   *)
(* is one step: api.fanOutEvent runs in a transaction that holds the event  *)
(* row.                                                                    *)
CONSTANTS
  Targets,      \* the subscriptions and the wait of one event
  Callers,      \* the keys that send it
  Restricted,   \* the one caller bound to an environment or short of a scope
  Allowed,      \* the targets that caller may act on
  Guard         \* a refusal of the caller does not replace a failure

VARIABLES stored, outcome, lost

vars == <<stored, outcome, lost>>

Outcomes == {"none", "failed", "done", "rejected"}

May(c, t) == c # Restricted \/ t \in Allowed

TypeOK ==
  /\ stored \in BOOLEAN
  /\ outcome \in [Targets -> Outcomes]
  /\ lost \in BOOLEAN

Init ==
  /\ stored = FALSE
  /\ outcome = [t \in Targets |-> "none"]
  /\ lost = FALSE

\* The first delivery hands the event to every target.
First(c) ==
  /\ ~stored
  /\ stored' = TRUE
  /\ \E result \in [Targets -> {"done", "failed"}] :
       outcome' = [t \in Targets |-> IF May(c, t) THEN result[t] ELSE "rejected"]
  /\ UNCHANGED lost

\* A redelivery hands it only to the targets that failed. lost records a
\* failure that a caller with no right to the target settled.
Again(c) ==
  /\ stored
  /\ \E result \in [Targets -> {"done", "failed"}] :
       outcome' = [t \in Targets |->
         IF outcome[t] # "failed" THEN outcome[t]
         ELSE IF May(c, t) THEN result[t]
         ELSE IF Guard THEN "failed" ELSE "rejected"]
  /\ lost' = (lost \/ \E t \in Targets :
                outcome[t] = "failed" /\ ~May(c, t) /\ outcome'[t] # "failed")
  /\ UNCHANGED stored

Next == \E c \in Callers : First(c) \/ Again(c)

Spec == Init /\ [][Next]_vars

FailureWaitsForAnEntitledCaller == ~lost
=============================================================================
