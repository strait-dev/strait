------------------------------ MODULE Budgets ------------------------------
(* One cost budget with on_breach = hold, shared by a few runs and kept as a
   counter row (spent, reserved) next to the ledger: claims and the reservation
   each takes, a check that fails, the cost write that settles a reservation,
   claim holders that crash between the two, the expiry of reservations that no
   longer count, the seeding of the counter row from the ledger, held runs and
   the two ways they are released. See README.md. *)
EXTENDS Naturals, FiniteSets, TLC, RunFSM

CONSTANTS
  Runs,             \* runs charged against the budget
  Sweepers,         \* server processes releasing held runs
  NoOne,            \* a sweeper has no target
  StartLimit,       \* budget at the start, in cost units
  Price,            \* what one run costs, which is what its claim reserves
  MaxLost,          \* claim holders that crash or stall
  MaxCancels,
  MaxApprovals,
  MaxRaises,
  MaxResumes,       \* ordinary resume calls on a held run
  MaxFails,         \* admission checks that fail with a database error
  MaxReseeds,       \* times the counter row is thrown away (new window, timezone)
  FailClosed,       \* a failed check queues the run again instead of calling it
  AtomicReserve,    \* the room check and the reservation are one locked update
  AtomicSettle,     \* ledger row, spent and reservation delete commit together
  DeleteDecrements, \* deleting a reservation takes it off the counter
  CountFinishing,   \* a finished run's reservation counts until its cost lands
  ReleaseCas,       \* a release first closes the open hold, once
  SeedLock,         \* seeding the counter row excludes every writer
  WorkflowRuns,     \* the runs of Runs that are workflow runs: each claim is one call
  MaxCalls,         \* calls a workflow run makes before it ends
  WorkflowAdmits,   \* a call of a workflow run takes usage.Budgets.Admit at its claim, as a job run does
  MaxPauses,        \* times a person pauses a run
  PauseEndsHold,    \* a person's pause of a held run closes its hold
  HoldNamesClaim,   \* a hold is over once the run has left the claim generation it was held at
  CallSettles,      \* the end of a call charges it and deletes its reservation in one transaction
  HoldKeepsRow      \* a workflow run held at its claim gets its open cost_holds row, as a job run does

VARIABLES
  state, gen,       \* runs.state, runs.ready_generation
  lapsed,           \* a finished run's cost grace has passed
  resv, resvAmt,    \* cost_reservations: claim generation (0 = no row), amount
  charged, spend,   \* the ledger: runs with a row, and the sum
  wfCharged,        \* the ledger rows of workflow calls: <<run, claim>>, one per call
  calls,            \* calls a workflow run made
  approvedCharged, strayCharged,
  cSpent, cReserved, \* cost_budget_counters
  seeded,           \* the counter row exists for the current window
  seedPc, seedSpent, seedReserved,
  limit,
  hold,             \* cost_holds: none, open, closed
  holdGen,          \* the claim generation the run was held at
  held, released,   \* times a run was held, and released from a hold
  approved,         \* a person approved the run past the hold budget
  byPerson,         \* a person paused the run, and nobody resumed it
  overruled,        \* a sweep queued a run that a person had paused
  falseHold,        \* a run was held although the budget had room
  pc, seen,         \* the claim holder of each run
  stray,            \* a claim that lost its run and may still record its cost
  spc, target,      \* each sweeper
  n                 \* bounded events that happened so far

runVars == <<state, gen, lapsed>>
resvVars == <<resv, resvAmt>>
ledgerVars == <<charged, spend, approvedCharged, strayCharged, wfCharged, calls>>
rowVars == <<cSpent, cReserved, seeded>>
seedVars == <<seedPc, seedSpent, seedReserved>>
personVars == <<byPerson, overruled>>
holdVars == <<hold, holdGen, held, released, approved, falseHold, personVars>>
claimVars == <<pc, seen, stray>>
sweepVars == <<spc, target>>

vars == <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
          claimVars, sweepVars, n>>

(* store.costRunCounts: which reservations still count. *)
Counted(r) ==
  /\ resv[r] # 0
  /\ resv[r] = gen[r]
  /\ \/ state[r] \in {"queued", "running"}
     \/ CountFinishing /\ state[r] \in {"done", "canceled"} /\ ~lapsed[r]

(* The sum of the reservation rows of a set of runs. *)
Rows(S) == Price * Cardinality({r \in S : resv[r] # 0 /\ resvAmt[r] > 0})

(* domain.CostHold.Holds: the open hold is the one that paused the run. *)
Held(r) ==
  /\ hold[r] = "open" /\ state[r] = "paused"
  /\ HoldNamesClaim => holdGen[r] = gen[r]

Own(r) == IF resv[r] # 0 THEN resvAmt[r] ELSE 0

Jobs == Runs \ WorkflowRuns

(* Rows that no longer count. The counter still carries them until they go. *)
Stale == {r \in Runs : resv[r] # 0 /\ ~Counted(r)}

(* Writers of the ledger or of reservations take the seed lock shared, and the
   seeder takes it exclusive. *)
Writable == SeedLock => seedPc = "idle"

(* A decision needs the counter row. Without one the transaction rolls back and
   the row is seeded first. *)
Decidable == seeded /\ Writable

Init ==
  /\ state = [r \in Runs |-> "queued"]
  /\ gen = [r \in Runs |-> 1]
  /\ lapsed = [r \in Runs |-> FALSE]
  /\ resv = [r \in Runs |-> 0]
  /\ resvAmt = [r \in Runs |-> 0]
  /\ charged = [r \in Runs |-> FALSE]
  /\ spend = 0
  /\ wfCharged = {}
  /\ calls = [r \in Runs |-> 0]
  /\ approvedCharged = 0
  /\ strayCharged = 0
  /\ cSpent = 0
  /\ cReserved = 0
  /\ seeded = FALSE
  /\ seedPc = "idle"
  /\ seedSpent = 0
  /\ seedReserved = 0
  /\ limit = StartLimit
  /\ hold = [r \in Runs |-> "none"]
  /\ holdGen = [r \in Runs |-> 0]
  /\ byPerson = [r \in Runs |-> FALSE]
  /\ overruled = FALSE
  /\ held = [r \in Runs |-> 0]
  /\ released = [r \in Runs |-> 0]
  /\ approved = [r \in Runs |-> FALSE]
  /\ falseHold = FALSE
  /\ pc = [r \in Runs |-> "idle"]
  /\ seen = [r \in Runs |-> 0]
  /\ stray = [r \in Runs |-> FALSE]
  /\ spc = [s \in Sweepers |-> "idle"]
  /\ target = [s \in Sweepers |-> NoOne]
  /\ n = [lost |-> 0, cancels |-> 0, approvals |-> 0, raises |-> 0,
          resumes |-> 0, fails |-> 0, reseeds |-> 0, pauses |-> 0]

-----------------------------------------------------------------------------
(* Writes to the reservation rows and what they do to the counter. *)

(* Delete the rows of S; the delete takes their amounts off the counter. *)
DropRows(S) ==
  /\ resv' = [r \in Runs |-> IF r \in S THEN 0 ELSE resv[r]]
  /\ resvAmt' = [r \in Runs |-> IF r \in S THEN 0 ELSE resvAmt[r]]

Off(S) == IF seeded /\ DeleteDecrements THEN Rows(S) ELSE 0

(* Insert or replace r's row, after deleting the rows of S, and add it to the
   counter. A run whose price is already recorded reserves nothing. *)
Amount(r) == IF charged[r] \/ <<r, gen[r]>> \in wfCharged THEN 0 ELSE Price

ReserveAfter(r, g, S) ==
  /\ resv' = [x \in Runs |-> IF x = r THEN g ELSE IF x \in S THEN 0 ELSE resv[x]]
  /\ resvAmt' = [x \in Runs |->
                   IF x = r THEN Amount(r) ELSE IF x \in S THEN 0 ELSE resvAmt[x]]
  /\ cReserved' = cReserved - Off(S) - Own(r) + Amount(r)

-----------------------------------------------------------------------------
(* The claim holder: queue claim, then usage.Budgets.Admit. *)

Claim(r) ==
  /\ state[r] = "queued" /\ pc[r] = "idle"
  /\ state' = [state EXCEPT ![r] = "running"]
  /\ pc' = [pc EXCEPT ![r] = "check"]
  /\ UNCHANGED <<gen, lapsed, resvVars, ledgerVars, rowVars, seedVars, limit,
                 holdVars, seen, stray, sweepVars, n>>

(* The mutation: read the counter in one transaction, write it in another. *)
AdmitRead(r) ==
  /\ ~AtomicReserve
  /\ pc[r] = "check" /\ Decidable
  /\ seen' = [seen EXCEPT ![r] = cSpent + cReserved - Own(r)]
  /\ pc' = [pc EXCEPT ![r] = "write"]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 stray, sweepVars, n>>

(* The decision and its writes: reserve when the counter leaves room. When it
   does not, expire the rows that no longer count and decide again, holding the
   run if there is still no room. The pause is a compare-and-set on the claim,
   so a canceled run is left alone. *)
AdmitDecide(r) ==
  /\ pc[r] = (IF AtomicReserve THEN "check" ELSE "write")
  /\ Decidable
  /\ seen' = [seen EXCEPT ![r] = 0]
  /\ LET use == IF AtomicReserve THEN cSpent + cReserved - Own(r) ELSE seen[r]
         stale == IF use < limit THEN {} ELSE Stale \ {r}
         fresh == IF use < limit THEN use ELSE use - Off(stale)
     IN
       IF state[r] # "running"
         THEN /\ pc' = [pc EXCEPT ![r] = "idle"]
              /\ UNCHANGED <<state, resvVars, cReserved, hold, holdGen, held, falseHold>>
         ELSE IF fresh >= limit /\ ~approved[r]
                THEN /\ state' = [state EXCEPT ![r] = "paused"]
                     /\ hold' = [hold EXCEPT ![r] =
                                    IF r \in WorkflowRuns /\ ~HoldKeepsRow THEN @ ELSE "open"]
                     /\ holdGen' = [holdGen EXCEPT ![r] = gen[r]]
                     /\ held' = [held EXCEPT ![r] = IF hold[r] = "open" THEN @ ELSE @ + 1]
                     /\ DropRows(stale \cup {r})
                     /\ cReserved' = cReserved - Off(stale \cup {r})
                     /\ falseHold' = (falseHold \/
                          spend + Rows({x \in Runs \ {r} : Counted(x)}) < limit)
                     /\ pc' = [pc EXCEPT ![r] = "idle"]
                ELSE /\ ReserveAfter(r, gen[r], stale)
                     /\ pc' = [pc EXCEPT ![r] = "exec"]
                     /\ UNCHANGED <<state, hold, holdGen, held, falseHold>>
  /\ UNCHANGED <<gen, lapsed, ledgerVars, cSpent, seeded, seedVars, limit, released,
                 approved, personVars, stray, sweepVars, n>>

(* The check fails with a database error, and its transaction rolls back:
   worker.Executor.deferRun queues the run again with a delay. When that write
   fails too the run stays claimed and is never called, until the reaper takes
   it back. *)
AdmitFail(r, requeued) ==
  /\ n.fails < MaxFails
  /\ pc[r] \in {"check", "write"}
  /\ n' = [n EXCEPT !.fails = @ + 1]
  /\ seen' = [seen EXCEPT ![r] = 0]
  /\ IF ~FailClosed
       THEN /\ pc' = [pc EXCEPT ![r] = "exec"]
            /\ UNCHANGED <<state, gen>>
       ELSE IF requeued /\ state[r] = "running"
              THEN /\ state' = [state EXCEPT ![r] = "queued"]
                   /\ gen' = [gen EXCEPT ![r] = @ + 1]
                   /\ pc' = [pc EXCEPT ![r] = "idle"]
              ELSE /\ pc' = [pc EXCEPT ![r] =
                                IF state[r] = "running" THEN "stranded" ELSE "idle"]
                   /\ UNCHANGED <<state, gen>>
  /\ UNCHANGED <<lapsed, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 stray, sweepVars>>

-----------------------------------------------------------------------------
(* store.Queries.SettleCost: one ledger row per run, spent on the counter, then
   the reservation goes. *)

Charge(r) ==
  /\ spend' = IF charged[r] THEN spend ELSE spend + Price
  /\ cSpent' = IF seeded /\ ~charged[r] THEN cSpent + Price ELSE cSpent
  /\ approvedCharged' = IF ~charged[r] /\ approved[r]
                          THEN approvedCharged + Price ELSE approvedCharged
  /\ charged' = [charged EXCEPT ![r] = TRUE]
  /\ UNCHANGED <<wfCharged, calls>>

Settle(r) ==
  /\ r \in Jobs
  /\ pc[r] = "exec" /\ Writable
  /\ Charge(r)
  /\ IF AtomicSettle
       THEN /\ DropRows({r})
            /\ cReserved' = cReserved - Off({r})
            /\ pc' = [pc EXCEPT ![r] = "idle"]
       ELSE /\ UNCHANGED <<resvVars, cReserved>>
            /\ pc' = [pc EXCEPT ![r] = "drop"]
  /\ UNCHANGED <<runVars, strayCharged, seeded, seedVars, limit, holdVars, seen,
                 stray, sweepVars, n>>

SettleDrop(r) ==
  /\ pc[r] = "drop" /\ Writable
  /\ DropRows({r})
  /\ cReserved' = cReserved - Off({r})
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<runVars, ledgerVars, cSpent, seeded, seedVars, limit, holdVars,
                 seen, stray, sweepVars, n>>

(* The run's final move and its cost write happen in either order. *)
Finish(r) ==
  /\ r \in Jobs
  /\ state[r] = "running"
  /\ pc[r] = "exec" \/ (pc[r] = "idle" /\ charged[r])
  /\ state' = [state EXCEPT ![r] = "done"]
  /\ UNCHANGED <<gen, lapsed, resvVars, ledgerVars, rowVars, seedVars, limit,
                 holdVars, claimVars, sweepVars, n>>

Cancel(r) ==
  /\ n.cancels < MaxCancels
  /\ state[r] \in {"queued", "running", "paused"}
  /\ state' = [state EXCEPT ![r] = "canceled"]
  /\ n' = [n EXCEPT !.cancels = @ + 1]
  /\ UNCHANGED <<gen, lapsed, resvVars, ledgerVars, rowVars, seedVars, limit,
                 holdVars, claimVars, sweepVars>>

(* The process dies between the reservation and the cost write of a run that has
   ended: no cost row will ever land. *)
Die(r) ==
  /\ n.lost < MaxLost
  /\ state[r] \in {"done", "canceled"} /\ pc[r] = "exec"
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ n' = [n EXCEPT !.lost = @ + 1]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 seen, stray, sweepVars>>

(* The reaper requeues a run whose claim holder died or went silent between the
   reservation and the cost write. A silent holder (stray) that had made its
   call may still record its cost. *)
Lose(r, stalled) ==
  /\ n.lost < MaxLost
  /\ state[r] = "running" /\ pc[r] \in {"exec", "stranded"}
  /\ stalled => pc[r] = "exec" /\ r \in Jobs
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ stray' = [stray EXCEPT ![r] = stalled]
  /\ n' = [n EXCEPT !.lost = @ + 1]
  /\ UNCHANGED <<lapsed, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 seen, sweepVars>>

StraySettle(r) ==
  /\ stray[r] /\ Writable
  /\ Charge(r)
  /\ strayCharged' = IF charged[r] THEN strayCharged ELSE strayCharged + Price
  /\ DropRows({r})
  /\ cReserved' = cReserved - Off({r})
  /\ stray' = [stray EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<runVars, seeded, seedVars, limit, holdVars, pc, seen, sweepVars, n>>

(* The grace of a finished run passes. No cost write is still coming. *)
Lapse(r) ==
  /\ state[r] \in {"done", "canceled"} /\ ~lapsed[r]
  /\ resv[r] # 0
  /\ pc[r] \notin {"exec", "drop"} /\ ~stray[r]
  /\ lapsed' = [lapsed EXCEPT ![r] = TRUE]
  /\ UNCHANGED <<state, gen, resvVars, ledgerVars, rowVars, seedVars, limit,
                 holdVars, claimVars, sweepVars, n>>

(* usage.Budgets.ReleaseHeld starts with store.DeleteStaleCostReservations. *)
Expire(r) ==
  /\ r \in Stale /\ Writable
  /\ DropRows({r})
  /\ cReserved' = cReserved - Off({r})
  /\ UNCHANGED <<runVars, ledgerVars, cSpent, seeded, seedVars, limit, holdVars,
                 claimVars, sweepVars, n>>

-----------------------------------------------------------------------------
(* store.Queries.SeedCostBudgetCounters: the exclusive lock, then the ledger sum
   and the reservation sum, then the row. *)

SeedRead ==
  /\ ~seeded /\ seedPc = "idle"
  /\ seedPc' = "write"
  /\ seedSpent' = spend
  /\ seedReserved' = Rows(Runs)
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, limit, holdVars, claimVars,
                 sweepVars, n>>

SeedWrite ==
  /\ seedPc = "write"
  /\ cSpent' = seedSpent
  /\ cReserved' = seedReserved
  /\ seeded' = TRUE
  /\ seedPc' = "idle"
  /\ seedSpent' = 0
  /\ seedReserved' = 0
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, limit, holdVars, claimVars,
                 sweepVars, n>>

(* A new window or a timezone change makes the row stale: it is seeded again. *)
Invalidate ==
  /\ n.reseeds < MaxReseeds
  /\ seeded /\ seedPc = "idle"
  /\ seeded' = FALSE
  /\ cSpent' = 0
  /\ cReserved' = 0
  /\ n' = [n EXCEPT !.reseeds = @ + 1]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, seedVars, limit, holdVars, claimVars,
                 sweepVars>>

-----------------------------------------------------------------------------
(* usage.Budgets.ReleaseHeld: list the open holds, then one transaction each. *)

SweepList(s, r) ==
  /\ spc[s] = "idle"
  /\ hold[r] = "open" /\ state[r] = "paused"
  /\ target' = [target EXCEPT ![s] = r]
  /\ spc' = [spc EXCEPT ![s] = "release"]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 claimVars, n>>

(* Close the open hold, queue the run and reserve for its next claim only if
   there is room; otherwise everything rolls back. Without the compare-and-set
   the move to queued reports success even when another release made it first,
   because a repeated move is not a conflict. *)
SweepRelease(s) ==
  /\ spc[s] = "release" /\ Decidable
  /\ LET r == target[s] IN
       IF /\ cSpent + cReserved - Own(r) < limit
          /\ ReleaseCas => Held(r)
          /\ state[r] \in {"paused", "queued"}
         THEN /\ hold' = [hold EXCEPT ![r] = "closed"]
              /\ released' = [released EXCEPT ![r] = @ + 1]
              /\ state' = [state EXCEPT ![r] = "queued"]
              /\ gen' = [gen EXCEPT ![r] = IF state[r] = "paused" THEN @ + 1 ELSE @]
              /\ ReserveAfter(r, gen'[r], {})
              /\ overruled' = (overruled \/ byPerson[r])
              /\ byPerson' = [byPerson EXCEPT ![r] = FALSE]
         ELSE /\ hold' = [hold EXCEPT ![r] = IF ReleaseCas /\ @ = "open" /\ ~Held(r)
                                              THEN "closed" ELSE @]
              /\ UNCHANGED <<state, gen, resvVars, cReserved, released, personVars>>
  /\ spc' = [spc EXCEPT ![s] = "idle"]
  /\ target' = [target EXCEPT ![s] = NoOne]
  /\ UNCHANGED <<lapsed, ledgerVars, cSpent, seeded, seedVars, limit, holdGen, held,
                 approved, falseHold, claimVars, n>>

(* usage.Budgets.Approve: one transaction that reserves whatever the room. *)
Approve(r) ==
  /\ n.approvals < MaxApprovals
  /\ Decidable
  /\ Held(r)
  /\ hold' = [hold EXCEPT ![r] = "closed"]
  /\ released' = [released EXCEPT ![r] = @ + 1]
  /\ approved' = [approved EXCEPT ![r] = TRUE]
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ ReserveAfter(r, gen[r] + 1, {})
  /\ n' = [n EXCEPT !.approvals = @ + 1]
  /\ UNCHANGED <<lapsed, ledgerVars, cSpent, seeded, seedVars, limit, holdGen, held,
                 falseHold, personVars, claimVars, sweepVars>>

Raise ==
  /\ n.raises < MaxRaises
  /\ limit' = limit + Price
  /\ n' = [n EXCEPT !.raises = @ + 1]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, holdVars,
                 claimVars, sweepVars>>

(* The ordinary resume call. The hold stays open and the next claim decides. *)
Resume(r) ==
  /\ n.resumes < MaxResumes
  /\ state[r] = "paused"
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ n' = [n EXCEPT !.resumes = @ + 1]
  /\ byPerson' = [byPerson EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<lapsed, resvVars, ledgerVars, rowVars, seedVars, limit, hold, holdGen,
                 held, released, approved, falseHold, overruled, claimVars, sweepVars>>

(* POST /v2/runs/{run_id}/pause on a running run. It writes no hold. *)
Pause(r) ==
  /\ n.pauses < MaxPauses
  /\ state[r] = "running" /\ pc[r] = "exec" /\ r \in Jobs
  /\ state' = [state EXCEPT ![r] = "paused"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ byPerson' = [byPerson EXCEPT ![r] = TRUE]
  /\ n' = [n EXCEPT !.pauses = @ + 1]
  /\ UNCHANGED <<lapsed, resvVars, ledgerVars, rowVars, seedVars, limit, hold, holdGen,
                 held, released, approved, falseHold, overruled, seen, stray, sweepVars>>

(* The pause of a run that the budget already holds (store.PauseWorkflowRun). The run stays
   where it is, and from now on a person holds it, so no release may find the hold. *)
PauseHeld(r) ==
  /\ n.pauses < MaxPauses
  /\ Held(r)
  /\ hold' = IF PauseEndsHold THEN [hold EXCEPT ![r] = "closed"] ELSE hold
  /\ byPerson' = [byPerson EXCEPT ![r] = TRUE]
  /\ n' = [n EXCEPT !.pauses = @ + 1]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdGen, held,
                 released, approved, falseHold, overruled, claimVars, sweepVars>>

-----------------------------------------------------------------------------
(* Workflow runs. Each claim is one call: the executor admits it (admitRun,
   usage.Budgets.Admit), and the end of the call (store.EndWorkflowCall with
   store.SettleWorkflowCallCost) writes the ledger row of that call, keyed by
   run and claim, and deletes the reservation of that claim in the transaction
   that moves the run: to queued for its next call, or to its end. *)

(* The code before: the executor handed a claimed workflow run to the engine
   before any budget check, so the call reserved nothing. *)
WfSkipAdmit(r) ==
  /\ r \in WorkflowRuns /\ ~WorkflowAdmits
  /\ pc[r] = "check"
  /\ pc' = [pc EXCEPT ![r] = "exec"]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 seen, stray, sweepVars, n>>

WfCallEnd(r) ==
  /\ r \in WorkflowRuns
  /\ pc[r] = "exec" /\ state[r] = "running" /\ Writable
  /\ LET key == <<r, gen[r]>>
         new == key \notin wfCharged
     IN /\ wfCharged' = wfCharged \cup {key}
        /\ spend' = IF new THEN spend + Price ELSE spend
        /\ cSpent' = IF seeded /\ new THEN cSpent + Price ELSE cSpent
        /\ approvedCharged' = IF new /\ approved[r] THEN approvedCharged + Price ELSE approvedCharged
  /\ IF CallSettles /\ resv[r] = gen[r]
       THEN /\ DropRows({r})
            /\ cReserved' = cReserved - Off({r})
       ELSE UNCHANGED <<resvVars, cReserved>>
  /\ calls' = [calls EXCEPT ![r] = @ + 1]
  /\ IF calls[r] + 1 < MaxCalls
       THEN /\ state' = [state EXCEPT ![r] = "queued"]
            /\ gen' = [gen EXCEPT ![r] = @ + 1]
       ELSE /\ state' = [state EXCEPT ![r] = "done"]
            /\ UNCHANGED gen
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<lapsed, charged, strayCharged, seeded, seedVars, limit, holdVars,
                 seen, stray, sweepVars, n>>

(* The end of a call whose claim is gone (the run was canceled or ended by its
   deadline) moves nothing and settles nothing: its reservation counts while the
   run is finishing and then expires. *)
WfCallLate(r) ==
  /\ r \in WorkflowRuns
  /\ pc[r] = "exec" /\ state[r] # "running"
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<runVars, resvVars, ledgerVars, rowVars, seedVars, limit, holdVars,
                 seen, stray, sweepVars, n>>

Next ==
  \/ \E r \in Runs :
       \/ Claim(r) \/ AdmitRead(r) \/ AdmitDecide(r)
       \/ \E requeued \in BOOLEAN : AdmitFail(r, requeued)
       \/ Settle(r) \/ SettleDrop(r) \/ Finish(r) \/ Cancel(r) \/ Die(r)
       \/ WfSkipAdmit(r) \/ WfCallEnd(r) \/ WfCallLate(r)
       \/ \E stalled \in BOOLEAN : Lose(r, stalled)
       \/ StraySettle(r) \/ Lapse(r) \/ Expire(r) \/ Approve(r) \/ Resume(r) \/ Pause(r) \/ PauseHeld(r)
  \/ \E s \in Sweepers :
       \/ \E r \in Runs : SweepList(s, r)
       \/ SweepRelease(s)
  \/ SeedRead \/ SeedWrite \/ Invalidate \/ Raise

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Jobs) \cup Permutations(WorkflowRuns) \cup Permutations(Sweepers)

-----------------------------------------------------------------------------

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
Real(s) == CASE s = "done" -> {"completed", "failed", "dead_letter", "timed_out"} [] OTHER -> {s}
RunMovesLegal == [][\A r \in Runs : LiftedStep(Real(state[r]), Real(state'[r]))]_vars

TypeOK ==
  /\ state \in [Runs -> {"queued", "running", "paused", "done", "canceled"}]
  /\ hold \in [Runs -> {"none", "open", "closed"}]
  /\ pc \in [Runs -> {"idle", "check", "write", "exec", "drop", "stranded"}]
  /\ spc \in [Sweepers -> {"idle", "release"}]
  /\ seedPc \in {"idle", "write"}
  /\ seeded \in BOOLEAN

(* Spend passes the budget by less than one run's price, plus what a person
   approved and what a claim that had lost its run recorded afterwards. *)
NoOverspend == spend <= limit + (Price - 1) + approvedCharged + strayCharged

(* A run's cost is counted once: as a reservation or as spend, never both, at
   most once in spend, and the counter row says what the ledger and the
   reservation rows say. *)
CountedOnce ==
  /\ spend = Price * (Cardinality({r \in Runs : charged[r]}) + Cardinality(wfCharged))
  /\ \A r \in Runs : ~(charged[r] /\ resv[r] # 0 /\ resvAmt[r] > 0)
  /\ seeded => cSpent = spend /\ cReserved = Rows(Runs)

(* The reservation of a workflow call is settled with its call: no call is
   both in the ledger and still reserved. *)
CallSettledOnce ==
  \A r \in WorkflowRuns : ~(resv[r] # 0 /\ resvAmt[r] > 0 /\ <<r, resv[r]>> \in wfCharged)

(* A run the budget held is never lost: while it is paused its hold is open, so
   usage.Budgets.ReleaseHeld and an approval can find it. A run that a person paused is
   theirs to resume. *)
HeldRunKept == \A r \in Runs : state[r] = "paused" => Held(r) \/ byPerson[r]

(* Every hold is released at most once. *)
ReleasedOnce == \A r \in Runs : released[r] <= held[r]

(* The counter over-counts rows that no longer count, and that never holds a run
   the sum over counted reservations would have admitted. *)
NoFalseHold == ~falseHold

(* A pause that a person made ends when a person says so, not when a budget has room. *)
PersonPauseKept == ~overruled

=============================================================================
