------------------------------ MODULE GatePark ------------------------------
(* The runs of one endpoint behind its gate (the circuit breaker and health   *)
(* score together). A claimed run that the closed gate refuses goes back to   *)
(* queued and is parked, on the same attempt. While the gate is closed the    *)
(* reconciler releases one run when a probe is due; once a probe succeeds it  *)
(* releases the rest.                                                         *)

EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
  Runs,
  MaxAttempts,       \* calls a run may make before it ends dead_letter
  MaxOutages,        \* times a healthy endpoint starts failing
  SweepProbes,       \* FALSE: nothing is released while the gate is closed
  OneProbeAtATime,   \* FALSE: a sweep releases a probe while one is pending
  RefusalSpends,     \* TRUE: a refusal counts against a budget of one
  CrashBudget        \* worker crashes between a claim and its call

VARIABLES
  state,     \* runs.state: queued, running, completed or dead
  parked,    \* the run_parked row of each run: none, gated or released
  ready,     \* runs with a live ready event
  attempts,  \* calls each run has made
  up,        \* the endpoint answers
  closed,    \* the gate refuses calls
  due,       \* a closed gate owes the endpoint one probe call
  probing,   \* the running run that holds the probe
  probes,    \* runs a sweep released as probes and nothing claimed yet
  refusals,  \* refusals of each run, counted only by RefusalSpends
  outages, crashes

vars == <<state, parked, ready, attempts, up, closed, due, probing, probes,
          refusals, outages, crashes>>

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
Real(s) == CASE s = "dead" -> {"dead_letter", "failed"} [] OTHER -> {s}
RunMovesLegal == [][\A r \in Runs : LiftedStep(Real(state[r]), Real(state'[r]))]_vars

TypeOK ==
  /\ state \in [Runs -> {"queued", "running", "completed", "dead"}]
  /\ parked \in [Runs -> {"none", "gated", "released"}]
  /\ ready \subseteq Runs /\ probing \subseteq Runs /\ probes \subseteq Runs
  /\ attempts \in [Runs -> 0..MaxAttempts]
  /\ up \in BOOLEAN /\ closed \in BOOLEAN /\ due \in BOOLEAN

Init ==
  /\ state = [r \in Runs |-> "queued"]
  /\ parked = [r \in Runs |-> "none"]
  /\ ready = Runs
  /\ attempts = [r \in Runs |-> 0]
  /\ up \in BOOLEAN
  /\ closed = FALSE /\ due = FALSE
  /\ probing = {} /\ probes = {}
  /\ refusals = [r \in Runs |-> 0]
  /\ outages = 0 /\ crashes = 0

Claim(r) ==
  /\ state[r] = "queued" /\ r \in ready
  /\ state' = [state EXCEPT ![r] = "running"]
  /\ parked' = [parked EXCEPT ![r] = "none"]
  /\ ready' = ready \ {r}
  /\ probes' = probes \ {r}
  /\ UNCHANGED <<attempts, up, closed, due, probing, refusals, outages, crashes>>

(* The guard refuses: the run returns to queued and is parked in the same     *)
(* transaction. No call was made, so no attempt is spent.                     *)
Refuse(r) ==
  /\ state[r] = "running" /\ r \notin probing
  /\ closed /\ ~due
  /\ IF RefusalSpends /\ refusals[r] >= 1
     THEN /\ state' = [state EXCEPT ![r] = "dead"]
          /\ UNCHANGED <<parked, refusals>>
     ELSE /\ state' = [state EXCEPT ![r] = "queued"]
          /\ parked' = [parked EXCEPT ![r] = "gated"]
          /\ refusals' = [refusals EXCEPT ![r] = IF RefusalSpends THEN 1 ELSE 0]
  /\ UNCHANGED <<ready, attempts, up, closed, due, probing, probes, outages, crashes>>

(* ClaimEndpointHealthProbe: one caller gets the probe that is due. *)
TakeProbe(r) ==
  /\ state[r] = "running" /\ r \notin probing
  /\ closed /\ due
  /\ probing' = probing \cup {r}
  /\ due' = FALSE
  /\ UNCHANGED <<state, parked, ready, attempts, up, closed, probes, refusals,
                 outages, crashes>>

(* The call is made and its answer moves the gate. A failure closes it; the  *)
(* real gate takes several, which only delays the closing.                    *)
Call(r) ==
  /\ state[r] = "running"
  /\ ~closed \/ r \in probing
  /\ attempts' = [attempts EXCEPT ![r] = @ + 1]
  /\ IF up
     THEN /\ state' = [state EXCEPT ![r] = "completed"]
          /\ closed' = FALSE /\ due' = FALSE
          /\ UNCHANGED ready
     ELSE /\ closed' = TRUE /\ due' = FALSE
          /\ IF attempts[r] + 1 >= MaxAttempts
             THEN state' = [state EXCEPT ![r] = "dead"] /\ UNCHANGED ready
             ELSE state' = [state EXCEPT ![r] = "queued"] /\ ready' = ready \cup {r}
  /\ probing' = probing \ {r}
  /\ UNCHANGED <<parked, up, probes, refusals, outages, crashes>>

(* The worker dies before the call; the reaper queues the run again. *)
Crash(r) ==
  /\ state[r] = "running" /\ crashes < CrashBudget
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ ready' = ready \cup {r}
  /\ probing' = probing \ {r}
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<parked, attempts, up, closed, due, probes, refusals, outages>>

Cooldown ==
  /\ closed /\ ~due
  /\ due' = TRUE
  /\ UNCHANGED <<state, parked, ready, attempts, up, closed, probing, probes,
                 refusals, outages, crashes>>

Gated == {r \in Runs : state[r] = "queued" /\ parked[r] = "gated"}

Release(set) ==
  /\ parked' = [r \in Runs |-> IF r \in set THEN "released" ELSE parked[r]]
  /\ ready' = ready \cup set

(* The probe goes to a run that has made the fewest calls, so an outage      *)
(* spreads what its probes cost across the backlog.                           *)
SweepClosed ==
  /\ SweepProbes /\ closed /\ due
  /\ OneProbeAtATime => probes = {}
  /\ \E r \in Gated :
       /\ \A other \in Gated : attempts[r] <= attempts[other]
       /\ Release({r})
       /\ probes' = probes \cup {r}
  /\ UNCHANGED <<state, attempts, up, closed, due, probing, refusals, outages, crashes>>

SweepOpen ==
  /\ ~closed /\ Gated # {}
  /\ Release(Gated)
  /\ probes' = {}
  /\ UNCHANGED <<state, attempts, up, closed, due, probing, refusals, outages, crashes>>

Recover ==
  /\ ~up
  /\ up' = TRUE
  /\ UNCHANGED <<state, parked, ready, attempts, closed, due, probing, probes,
                 refusals, outages, crashes>>

Fail ==
  /\ up /\ outages < MaxOutages
  /\ up' = FALSE
  /\ outages' = outages + 1
  /\ UNCHANGED <<state, parked, ready, attempts, closed, due, probing, probes,
                 refusals, crashes>>

Next ==
  \/ Cooldown \/ SweepClosed \/ SweepOpen \/ Recover \/ Fail
  \/ \E r \in Runs : Claim(r) \/ Refuse(r) \/ TakeProbe(r) \/ Call(r) \/ Crash(r)

Fairness ==
  /\ WF_vars(Cooldown) /\ WF_vars(SweepClosed) /\ WF_vars(SweepOpen)
  /\ WF_vars(Recover)
  /\ \A r \in Runs :
       /\ WF_vars(Claim(r))
       /\ WF_vars(Refuse(r) \/ TakeProbe(r) \/ Call(r))

Spec == Init /\ [][Next]_vars /\ Fairness

(* A run ends dead only after making every call it is allowed. *)
NoUncalledDeadLetter == \A r \in Runs : state[r] = "dead" => attempts[r] = MaxAttempts
(* A closed gate has at most one released probe waiting to be claimed. *)
OnePendingProbe == closed => Cardinality(probes) <= 1
(* Once the endpoint stops failing, no run stays behind the gate. *)
EveryRunEnds == <>(\A r \in Runs : state[r] \in {"completed", "dead"})
=============================================================================
