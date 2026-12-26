---------------------------- MODULE Redelivery ----------------------------
(* One event that several senders send under one dedupe key, when they      *)
(* differ in what they reach. A send is one step: triggers.Service.Send    *)
(* runs in a transaction that holds the dedupe key.                        *)
EXTENDS Naturals

CONSTANTS
  KeepsDue,     \* a target outside the reach of a sender stays due
  OwnPayload    \* a target gets the payload of the send that starts it

Targets == {"production", "staging", "none"}
Senders == {"project", "production", "staging"}

\* The event triggers and waits each sender reaches. One target is in no
\* environment, so only the sender of the project reaches it.
Reach == [project |-> Targets, production |-> {"production"}, staging |-> {"staging"}]

VARIABLES first, outcome, runs, payload

vars == <<first, outcome, runs, payload>>

Nobody == "nobody"
Open == {"due", "failed"}

TypeOK ==
  /\ first \in Senders \cup {Nobody}
  /\ outcome \in [Targets -> {"none", "due", "failed", "done", "skipped"}]
  /\ runs \in [Targets -> 0..2]
  /\ payload \in [Targets -> Senders \cup {Nobody}]

Init ==
  /\ first = Nobody
  /\ outcome = [t \in Targets |-> "none"]
  /\ runs = [t \in Targets |-> 0]
  /\ payload = [t \in Targets |-> Nobody]

\* A failed target is rolled back, so it has no run. A filter may leave a
\* target out, which decides it as well.
Send(s) ==
  /\ first' = IF first = Nobody THEN s ELSE first
  /\ \E result \in [Targets -> {"done", "failed", "skipped"}] :
       LET mine == {t \in Targets : t \in Reach[s] /\ outcome[t] \in Open \cup {"none"}}
           started == {t \in mine : result[t] = "done"}
       IN /\ outcome' = [t \in Targets |->
               IF t \in mine THEN result[t]
               ELSE IF outcome[t] = "none" THEN (IF KeepsDue THEN "due" ELSE "skipped")
               ELSE outcome[t]]
          /\ runs' = [t \in Targets |-> IF t \in started /\ runs[t] < 2 THEN runs[t] + 1 ELSE runs[t]]
          /\ payload' = [t \in Targets |-> IF t \in started THEN (IF OwnPayload THEN s ELSE first') ELSE payload[t]]

Next == \E s \in Senders : Send(s)

Spec == Init /\ [][Next]_vars

\* Nothing runs twice.
Once == \A t \in Targets : runs[t] <= 1

\* A target never has the payload of a sender that does not reach it.
PayloadOfASenderThatReaches ==
  \A t \in Targets : payload[t] # Nobody => t \in Reach[payload[t]]

\* Only a sender that reaches a target decides it: what no such sender had stays open.
OnlyReachDecides ==
  [][\A s \in Senders : Send(s) =>
       \A t \in Targets \ Reach[s] : outcome[t] \in Open \cup {"none"} => outcome'[t] \in Open]_vars
=============================================================================
