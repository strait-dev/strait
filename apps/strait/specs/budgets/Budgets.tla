------------------------------ MODULE Budgets ------------------------------
(* One cost budget with on_breach = hold, shared by a few runs: their claims,
   the reservation each claim takes, a check that fails, the cost write that
   settles a reservation, held runs and the two ways they are released. See
   README.md. *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  Runs,           \* runs charged against the budget
  Sweepers,       \* server processes releasing held runs
  NoOne,          \* the lock is free, or a sweeper has no target
  StartLimit,     \* budget at the start, in cost units
  Price,          \* what one run costs, which is what its claim reserves
  MaxLost,        \* claims that crash or stall
  MaxCancels,
  MaxApprovals,
  MaxRaises,
  MaxResumes,     \* ordinary resume calls on a held run
  MaxFails,       \* admission checks that fail with a database error
  FailClosed,     \* a failed check queues the run again instead of calling it
  UseLock,        \* admission and release hold the budget's advisory lock
  OneSnapshot,    \* spend and reservations are read by one statement
  AtomicSettle,   \* the cost row and the reservation delete commit together
  CountFinishing, \* a finished run's reservation counts until its cost lands
  ReleaseCas      \* a release first closes the open hold, once

VARIABLES
  state, gen,     \* runs.state, runs.ready_generation
  resv, resvAmt,  \* cost_reservations: claim generation (0 = no row) and amount
  charged,        \* the run's price is in the ledger
  spend, limit,
  hold,           \* cost_holds: none, open, closed
  held, released, \* times a run was held, and released from a hold
  approved,       \* a person approved the run past the hold budget
  pc, seen,       \* the claim holder of each run
  spc, target,    \* each sweeper
  sseen,
  lock,
  stray,          \* a claim that lost its run and may still record its cost
  strayCharged, approvedCharged,
  lost, cancels, approvals, raises, resumes,
  fails

vars == <<state, gen, resv, resvAmt, charged, spend, limit, hold, held, released,
          approved, pc, seen, spc, target, sseen, lock, stray, strayCharged,
          approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

Min(a, b) == IF a < b THEN a ELSE b

(* store.SumCostBudgetUse: which reservations still count. *)
Counted(r) ==
  /\ resv[r] # 0
  /\ resv[r] = gen[r]
  /\ \/ state[r] \in {"queued", "running"}
     \/ CountFinishing /\ state[r] \in {"done", "canceled"}

Reserved(except) ==
  Price * Cardinality({r \in Runs \ {except} : Counted(r) /\ resvAmt[r] > 0})

Reserve(r, g) ==
  /\ resv' = [resv EXCEPT ![r] = g]
  \* A run whose price is already recorded reserves nothing.
  /\ resvAmt' = [resvAmt EXCEPT ![r] = IF charged[r] THEN 0 ELSE Price]

Free(owner) == IF lock = owner THEN NoOne ELSE lock

Init ==
  /\ state = [r \in Runs |-> "queued"]
  /\ gen = [r \in Runs |-> 1]
  /\ resv = [r \in Runs |-> 0]
  /\ resvAmt = [r \in Runs |-> 0]
  /\ charged = [r \in Runs |-> FALSE]
  /\ spend = 0
  /\ limit = StartLimit
  /\ hold = [r \in Runs |-> "none"]
  /\ held = [r \in Runs |-> 0]
  /\ released = [r \in Runs |-> 0]
  /\ approved = [r \in Runs |-> FALSE]
  /\ pc = [r \in Runs |-> "idle"]
  /\ seen = [r \in Runs |-> 0]
  /\ spc = [s \in Sweepers |-> "idle"]
  /\ target = [s \in Sweepers |-> NoOne]
  /\ sseen = [s \in Sweepers |-> 0]
  /\ lock = NoOne
  /\ stray = [r \in Runs |-> FALSE]
  /\ strayCharged = 0
  /\ approvedCharged = 0
  /\ lost = 0 /\ cancels = 0 /\ approvals = 0 /\ raises = 0 /\ resumes = 0
  /\ fails = 0

-----------------------------------------------------------------------------
(* The claim holder: queue claim, then usage.Budgets.Admit in one transaction. *)

Claim(r) ==
  /\ state[r] = "queued" /\ pc[r] = "idle"
  /\ state' = [state EXCEPT ![r] = "running"]
  /\ pc' = [pc EXCEPT ![r] = "lock"]
  /\ UNCHANGED <<gen, resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

AdmitLock(r) ==
  /\ pc[r] = "lock"
  /\ UseLock => lock = NoOne
  /\ lock' = IF UseLock THEN r ELSE lock
  /\ pc' = [pc EXCEPT ![r] = "read"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, seen, spc, target, sseen, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

AdmitRead(r) ==
  /\ pc[r] = "read"
  /\ IF OneSnapshot
       THEN /\ seen' = [seen EXCEPT ![r] = spend + Reserved(r)]
            /\ pc' = [pc EXCEPT ![r] = "write"]
       ELSE /\ seen' = [seen EXCEPT ![r] = spend]
            /\ pc' = [pc EXCEPT ![r] = "read2"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

AdmitRead2(r) ==
  /\ pc[r] = "read2"
  /\ seen' = [seen EXCEPT ![r] = @ + Reserved(r)]
  /\ pc' = [pc EXCEPT ![r] = "write"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

(* Reserve and run, or move the run to paused and open a hold. The pause is a
   compare-and-set on the claim, so a canceled run is left alone. *)
AdmitWrite(r) ==
  /\ pc[r] = "write"
  /\ lock' = Free(r)
  /\ IF state[r] # "running"
       THEN /\ pc' = [pc EXCEPT ![r] = "idle"]
            /\ UNCHANGED <<state, resv, resvAmt, hold, held>>
       ELSE IF seen[r] >= limit /\ ~approved[r]
              THEN /\ state' = [state EXCEPT ![r] = "paused"]
                   /\ hold' = [hold EXCEPT ![r] = "open"]
                   /\ held' = [held EXCEPT ![r] = IF hold[r] = "open" THEN @ ELSE @ + 1]
                   /\ resv' = [resv EXCEPT ![r] = 0]
                   /\ resvAmt' = [resvAmt EXCEPT ![r] = 0]
                   /\ pc' = [pc EXCEPT ![r] = "idle"]
              ELSE /\ Reserve(r, gen[r])
                   /\ hold' = [hold EXCEPT ![r] = IF @ = "open" THEN "closed" ELSE @]
                   /\ pc' = [pc EXCEPT ![r] = "exec"]
                   /\ UNCHANGED <<state, held>>
  /\ UNCHANGED <<gen, charged, spend, limit, released, approved, seen, spc, target,
                 sseen, stray, strayCharged, approvedCharged, lost, cancels,
                 approvals, raises, resumes, fails>>

(* The check fails with a database error, and its transaction rolls back:
   worker.Executor.deferRun queues the run again with a delay. When that write
   fails too the run stays claimed and is never called, until the reaper takes
   it back. *)
AdmitFail(r, requeued) ==
  /\ fails < MaxFails
  /\ pc[r] \in {"lock", "read", "read2", "write"}
  /\ fails' = fails + 1
  /\ lock' = Free(r)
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
  /\ UNCHANGED <<resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, seen, spc, target, sseen, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes>>

-----------------------------------------------------------------------------
(* store.SettleRunCost: one ledger row per run, then the reservation goes. *)

Charge(r) ==
  /\ spend' = IF charged[r] THEN spend ELSE spend + Price
  /\ approvedCharged' = IF ~charged[r] /\ approved[r]
                          THEN approvedCharged + Price ELSE approvedCharged
  /\ charged' = [charged EXCEPT ![r] = TRUE]

Drop(r) ==
  /\ resv' = [resv EXCEPT ![r] = 0]
  /\ resvAmt' = [resvAmt EXCEPT ![r] = 0]

Settle(r) ==
  /\ pc[r] = "exec"
  /\ Charge(r)
  /\ IF AtomicSettle
       THEN Drop(r) /\ pc' = [pc EXCEPT ![r] = "idle"]
       ELSE UNCHANGED <<resv, resvAmt>> /\ pc' = [pc EXCEPT ![r] = "drop"]
  /\ UNCHANGED <<state, gen, limit, hold, held, released, approved, seen, spc,
                 target, sseen, lock, stray, strayCharged, lost, cancels,
                 approvals, raises, resumes, fails>>

SettleDrop(r) ==
  /\ pc[r] = "drop"
  /\ Drop(r)
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<state, gen, charged, spend, limit, hold, held, released, approved,
                 seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

(* The run's final move and its cost write happen in either order. *)
Finish(r) ==
  /\ state[r] = "running"
  /\ pc[r] = "exec" \/ (pc[r] = "idle" /\ charged[r])
  /\ state' = [state EXCEPT ![r] = "done"]
  /\ UNCHANGED <<gen, resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, pc, seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

Cancel(r) ==
  /\ cancels < MaxCancels
  /\ state[r] \in {"queued", "running", "paused"}
  /\ state' = [state EXCEPT ![r] = "canceled"]
  /\ cancels' = cancels + 1
  /\ UNCHANGED <<gen, resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, pc, seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, approvals, raises, resumes, fails>>

(* The reaper requeues a run whose claim holder died or went silent. A silent
   holder (stray) that had made its call may still record its cost. *)
Lose(r, stalled) ==
  /\ lost < MaxLost
  /\ state[r] = "running" /\ pc[r] \in {"exec", "stranded"}
  /\ stalled => pc[r] = "exec"
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ pc' = [pc EXCEPT ![r] = "idle"]
  /\ stray' = [stray EXCEPT ![r] = stalled]
  /\ lost' = lost + 1
  /\ UNCHANGED <<resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, seen, spc, target, sseen, lock, strayCharged,
                 approvedCharged, cancels, approvals, raises, resumes, fails>>

StraySettle(r) ==
  /\ stray[r]
  /\ Charge(r)
  /\ strayCharged' = IF charged[r] THEN strayCharged ELSE strayCharged + Price
  /\ Drop(r)
  /\ stray' = [stray EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<state, gen, limit, hold, held, released, approved, pc, seen, spc,
                 target, sseen, lock, lost, cancels, approvals, raises, resumes, fails>>

-----------------------------------------------------------------------------
(* usage.Budgets.ReleaseHeld: list the open holds, then one transaction each. *)

SweepList(s, r) ==
  /\ spc[s] = "idle"
  /\ hold[r] = "open" /\ state[r] = "paused"
  /\ target' = [target EXCEPT ![s] = r]
  /\ spc' = [spc EXCEPT ![s] = "lock"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, pc, seen, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

SweepLock(s) ==
  /\ spc[s] = "lock"
  /\ UseLock => lock = NoOne
  /\ lock' = IF UseLock THEN s ELSE lock
  /\ spc' = [spc EXCEPT ![s] = "read"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, pc, seen, target, sseen, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

SweepRead(s) ==
  /\ spc[s] = "read"
  /\ sseen' = [sseen EXCEPT ![s] = Min(spend + Reserved(target[s]), limit + Price)]
  /\ spc' = [spc EXCEPT ![s] = "write"]
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, limit, hold, held,
                 released, approved, pc, seen, target, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, resumes, fails>>

(* Without the compare-and-set the move to queued reports success even when
   another release made it first, because a repeated move is not a conflict. *)
SweepWrite(s) ==
  /\ spc[s] = "write"
  /\ LET r == target[s] IN
       IF /\ sseen[s] < limit
          /\ ReleaseCas => (hold[r] = "open" /\ state[r] = "paused")
          /\ state[r] \in {"paused", "queued"}
         THEN /\ hold' = [hold EXCEPT ![r] = "closed"]
              /\ released' = [released EXCEPT ![r] = @ + 1]
              /\ state' = [state EXCEPT ![r] = "queued"]
              /\ gen' = [gen EXCEPT ![r] = IF state[r] = "paused" THEN @ + 1 ELSE @]
              /\ Reserve(r, gen'[r])
         ELSE UNCHANGED <<state, gen, resv, resvAmt, hold, released>>
  /\ lock' = Free(s)
  /\ spc' = [spc EXCEPT ![s] = "idle"]
  /\ target' = [target EXCEPT ![s] = NoOne]
  /\ sseen' = [sseen EXCEPT ![s] = 0]
  /\ UNCHANGED <<charged, spend, limit, held, approved, pc, seen, stray,
                 strayCharged, approvedCharged, lost, cancels, approvals, raises,
                 resumes, fails>>

(* usage.Budgets.Approve: one transaction under the lock. *)
Approve(r) ==
  /\ approvals < MaxApprovals
  /\ UseLock => lock = NoOne
  /\ hold[r] = "open" /\ state[r] = "paused"
  /\ hold' = [hold EXCEPT ![r] = "closed"]
  /\ released' = [released EXCEPT ![r] = @ + 1]
  /\ approved' = [approved EXCEPT ![r] = TRUE]
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ Reserve(r, gen[r] + 1)
  /\ approvals' = approvals + 1
  /\ UNCHANGED <<charged, spend, limit, held, pc, seen, spc, target, sseen, lock,
                 stray, strayCharged, approvedCharged, lost, cancels, raises,
                 resumes, fails>>

Raise ==
  /\ raises < MaxRaises
  /\ limit' = limit + Price
  /\ raises' = raises + 1
  /\ UNCHANGED <<state, gen, resv, resvAmt, charged, spend, hold, held, released,
                 approved, pc, seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, resumes, fails>>

(* The ordinary resume call. The hold stays open and the next claim decides. *)
Resume(r) ==
  /\ resumes < MaxResumes
  /\ state[r] = "paused"
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = @ + 1]
  /\ resumes' = resumes + 1
  /\ UNCHANGED <<resv, resvAmt, charged, spend, limit, hold, held, released,
                 approved, pc, seen, spc, target, sseen, lock, stray, strayCharged,
                 approvedCharged, lost, cancels, approvals, raises, fails>>

Next ==
  \/ \E r \in Runs :
       \/ Claim(r) \/ AdmitLock(r) \/ AdmitRead(r) \/ AdmitRead2(r) \/ AdmitWrite(r)
       \/ \E requeued \in BOOLEAN : AdmitFail(r, requeued)
       \/ Settle(r) \/ SettleDrop(r) \/ Finish(r) \/ Cancel(r)
       \/ \E stalled \in BOOLEAN : Lose(r, stalled)
       \/ StraySettle(r) \/ Approve(r) \/ Resume(r)
  \/ \E s \in Sweepers :
       \/ \E r \in Runs : SweepList(s, r)
       \/ SweepLock(s) \/ SweepRead(s) \/ SweepWrite(s)
  \/ Raise

Spec == Init /\ [][Next]_vars

Symmetry == Permutations(Runs) \cup Permutations(Sweepers)

-----------------------------------------------------------------------------

TypeOK ==
  /\ state \in [Runs -> {"queued", "running", "paused", "done", "canceled"}]
  /\ hold \in [Runs -> {"none", "open", "closed"}]
  /\ pc \in [Runs -> {"idle", "lock", "read", "read2", "write", "exec", "drop", "stranded"}]
  /\ spc \in [Sweepers -> {"idle", "lock", "read", "write"}]
  /\ lock \in Runs \cup Sweepers \cup {NoOne}

(* Spend passes the budget by less than one run's price, plus what a person
   approved and what a claim that had lost its run recorded afterwards. *)
NoOverspend == spend <= limit + (Price - 1) + approvedCharged + strayCharged

(* A run's cost is counted once: as a reservation or as spend, never both, and
   at most once in spend. *)
CountedOnce ==
  /\ spend = Price * Cardinality({r \in Runs : charged[r]})
  /\ \A r \in Runs : ~(charged[r] /\ Counted(r) /\ resvAmt[r] > 0)

(* Every hold is released at most once. *)
ReleasedOnce == \A r \in Runs : released[r] <= held[r]

=============================================================================
