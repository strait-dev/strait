----------------------------- MODULE Schedules -----------------------------
(* The claim of one schedule fire, by several scheduler instances that each  *)
(* run cron. One job or workflow schedule. Time is counted in minutes: the   *)
(* schedule is due at minutes 1..LastFire and then not again for a long      *)
(* time, so the latest due time grows old while the clock goes on.           *)
(* See README.md for what each action stands for.                            *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Instances,         \* scheduler processes
    Kinds,             \* subset of {"job", "workflow"}
    Policies,          \* subset of {"allow", "skip", "cancel_running"}
    LastFire,          \* the schedule is due at minutes 1..LastFire
    Lease,             \* cronWorkflowFireLease, in minutes
    MaxCrashes,        \* processes that die, and later start again
    MaxFaults,         \* fires that end in a transient error
    \* Guards of the code. A configuration that turns one off is a mutation.
    SplitClaim,        \* a job fire commits its claim by itself (FALSE in the code)
    LockBeforeCount,   \* a job fire locks the project before it counts
    HandledOnlyWhenRun,\* a refused workflow claim is handled only with a run
    UniqueFireKey,     \* one cron workflow run per fire key
    CountInRunTx       \* the run limit is counted in the creating transaction

VARIABLES
    kind, policy,      \* chosen once
    now,               \* minutes passed, capped at MaxClock
    claim,             \* idempotency_keys row of each fire time
    created,           \* runs ever created for each fire time
    active,            \* of those, how many are not finished
    skipped,           \* fire times decided without a run (overlap skip)
    inst,              \* each process
    lock,              \* pg_advisory_xact_lock of the project
    crashes, faults,
    overlapped         \* history: skip created a run beside an active one

vars == <<kind, policy, now, claim, created, active, skipped, inst, lock,
          crashes, faults, overlapped>>

FireTimes == 1..LastFire
MaxClock == LastFire + Lease + 1
NoOne == "noone"

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b

PCs == {"idle", "claim", "refused", "exists", "count", "lock", "commit",
        "trigger", "keep", "keepSkip"}

FreeClaim == [state |-> "free", owner |-> NoOne, left |-> 0]
KeptClaim == [state |-> "kept", owner |-> NoOne, left |-> 0]

TypeOK ==
    /\ kind \in Kinds
    /\ policy \in Policies
    /\ now \in 0..MaxClock
    /\ claim \in [FireTimes -> [state : {"free", "tx", "leased", "kept"},
                                owner : Instances \cup {NoOne},
                                left : 0..Lease]]
    /\ created \in [FireTimes -> 0..Cardinality(Instances)]
    /\ active \in [FireTimes -> 0..Cardinality(Instances)]
    /\ skipped \subseteq FireTimes
    /\ inst \in [Instances -> [up : BOOLEAN, timer : BOOLEAN,
                               handled : 0..LastFire, pc : PCs,
                               t : 0..LastFire]]
    /\ lock \in Instances \cup {NoOne}
    /\ crashes \in 0..MaxCrashes
    /\ faults \in 0..MaxFaults
    /\ overlapped \in BOOLEAN

Idle(up) == [up |-> up, timer |-> FALSE, handled |-> 0, pc |-> "idle", t |-> 0]

Init ==
    /\ kind \in Kinds
    /\ policy \in Policies
    /\ kind = "workflow" => policy # "cancel_running"
    /\ now = 0
    /\ claim = [t \in FireTimes |-> FreeClaim]
    /\ created = [t \in FireTimes |-> 0]
    /\ active = [t \in FireTimes |-> 0]
    /\ skipped = {}
    /\ inst = [i \in Instances |-> Idle(TRUE)]
    /\ lock = NoOne
    /\ crashes = 0
    /\ faults = 0
    /\ overlapped = FALSE

AnyActive == \E t \in FireTimes : active[t] > 0

Goto(i, pc) == inst' = [inst EXCEPT ![i].pc = pc]

\* The fire is over. markHandled when `handled` is TRUE.
Done(i, handled) ==
    inst' = [inst EXCEPT
              ![i].pc = "idle",
              ![i].t = 0,
              ![i].handled = IF handled THEN Max(@, inst[i].t) ELSE @]

Unlock(i) == lock' = IF lock = i THEN NoOne ELSE lock

---------------------------------------------------------------------------
(* Time, processes, and what starts a fire. *)

Tick ==
    /\ now < MaxClock \/ \E t \in FireTimes : claim[t].left > 0
    /\ now' = Min(now + 1, MaxClock)
    /\ claim' = [t \in FireTimes |->
                   IF claim[t].left > 0
                   THEN [claim[t] EXCEPT !.left = @ - 1]
                   ELSE claim[t]]
    \* The cron timer of every running process goes off at a due minute.
    /\ inst' = IF now' > now /\ now' <= LastFire
               THEN [i \in Instances |->
                       [inst[i] EXCEPT !.timer = inst[i].up]]
               ELSE inst
    /\ UNCHANGED <<kind, policy, created, active, skipped, lock, crashes,
                   faults, overlapped>>

\* timerFire: the latest due time.
Timer(i) ==
    /\ inst[i].up /\ inst[i].pc = "idle" /\ inst[i].timer
    /\ inst' = [inst EXCEPT ![i].timer = FALSE, ![i].pc = "claim",
                            ![i].t = Min(now, LastFire)]
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* LoadJobs -> missedFire: at start and every minute after.
Reload(i) ==
    /\ inst[i].up /\ inst[i].pc = "idle" /\ now >= 1
    /\ Min(now, LastFire) > inst[i].handled
    /\ inst' = [inst EXCEPT ![i].pc = "claim", ![i].t = Min(now, LastFire)]
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* What the database does when a fire's connection or transaction ends badly.
RolledBack(i) ==
    claim' = [t \in FireTimes |->
                IF claim[t].state = "tx" /\ claim[t].owner = i
                THEN FreeClaim ELSE claim[t]]

Crash(i) ==
    /\ inst[i].up /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ inst' = [inst EXCEPT ![i] = Idle(FALSE)]
    /\ RolledBack(i)
    /\ Unlock(i)
    /\ UNCHANGED <<kind, policy, now, created, active, skipped, faults,
                   overlapped>>

Restart(i) ==
    /\ ~inst[i].up
    /\ inst' = [inst EXCEPT ![i] = Idle(TRUE)]
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* A database or engine call of the fire returns an error. The process lives.
Fault(i) ==
    /\ inst[i].up /\ inst[i].pc # "idle" /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ Done(i, FALSE)
    /\ RolledBack(i)
    /\ Unlock(i)
    /\ UNCHANGED <<kind, policy, now, created, active, skipped, crashes,
                   overlapped>>

Finish(t) ==
    /\ active[t] > 0
    /\ active' = [active EXCEPT ![t] = @ - 1]
    /\ UNCHANGED <<kind, policy, now, claim, created, skipped, inst, lock,
                   crashes, faults, overlapped>>

---------------------------------------------------------------------------
(* A job fire: startCronJobRun, one transaction. *)

AfterClaim == IF policy = "skip" /\ ~LockBeforeCount THEN "count" ELSE "lock"

\* TryAcquireCronFire. A claim held by an open transaction blocks the insert.
JobClaim(i) ==
    /\ kind = "job" /\ inst[i].pc = "claim"
    /\ LET t == inst[i].t IN
       \/ /\ claim[t].state = "free"
          /\ claim' = [claim EXCEPT ![t] =
                         IF SplitClaim THEN KeptClaim
                         ELSE [state |-> "tx", owner |-> i, left |-> 0]]
          /\ Goto(i, AfterClaim)
       \/ /\ claim[t].state = "kept"          \* duplicate
          /\ Done(i, TRUE)
          /\ UNCHANGED claim
    /\ UNCHANGED <<kind, policy, now, created, active, skipped, lock, crashes,
                   faults, overlapped>>

\* CountActiveRunsForJob sees committed runs only. A skip commits the claim.
JobCount(i) ==
    /\ kind = "job" /\ inst[i].pc = "count"
    /\ IF AnyActive
       THEN /\ claim' = [claim EXCEPT ![inst[i].t] = KeptClaim]
            /\ skipped' = skipped \cup {inst[i].t}
            /\ Done(i, TRUE)
            /\ Unlock(i)
       ELSE /\ Goto(i, IF LockBeforeCount THEN "commit" ELSE "lock")
            /\ UNCHANGED <<claim, skipped, lock>>
    /\ UNCHANGED <<kind, policy, now, created, active, crashes, faults,
                   overlapped>>

\* pg_advisory_xact_lock of the project, held to the end of the fire.
JobLock(i) ==
    /\ kind = "job" /\ inst[i].pc = "lock" /\ lock = NoOne
    /\ lock' = i
    /\ Goto(i, IF policy = "skip" /\ LockBeforeCount THEN "count" ELSE "commit")
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped,
                   crashes, faults, overlapped>>

\* EnqueueInTx, the cancel_running cancel, and COMMIT.
JobCommit(i) ==
    /\ kind = "job" /\ inst[i].pc = "commit"
    /\ LET t == inst[i].t IN
       /\ created' = [created EXCEPT ![t] = @ + 1]
       /\ active' = IF policy = "cancel_running"
                    THEN [u \in FireTimes |-> IF u = t THEN 1 ELSE 0]
                    ELSE [active EXCEPT ![t] = @ + 1]
       /\ claim' = [claim EXCEPT ![t] = KeptClaim]
    /\ overlapped' = (overlapped \/ (policy = "skip" /\ AnyActive))
    /\ Done(i, TRUE)
    /\ Unlock(i)
    /\ UNCHANGED <<kind, policy, now, skipped, crashes, faults>>

---------------------------------------------------------------------------
(* A workflow fire: startCronWorkflowRun, one statement at a time. *)

\* TryAcquireCronFire with the short lease. The mutation reads a refused claim
\* on a fire time older than the lease as "the run exists".
WfClaim(i) ==
    /\ kind = "workflow" /\ inst[i].pc = "claim"
    /\ LET t == inst[i].t IN
       IF claim[t].state = "free"
          \/ (claim[t].state = "leased" /\ claim[t].left = 0)
       THEN /\ claim' = [claim EXCEPT ![t] =
                           [state |-> "leased", owner |-> i, left |-> Lease]]
            /\ Goto(i, "exists")
       ELSE /\ IF HandledOnlyWhenRun THEN Goto(i, "refused")
               ELSE Done(i, now - t > Lease)
            /\ UNCHANGED claim
    /\ UNCHANGED <<kind, policy, now, created, active, skipped, lock, crashes,
                   faults, overlapped>>

\* settleRefusedWorkflowFire: handled only when CronWorkflowRunExists.
WfRefused(i) ==
    /\ kind = "workflow" /\ inst[i].pc = "refused"
    /\ Done(i, created[inst[i].t] > 0)
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* CronWorkflowRunExists
WfExists(i) ==
    /\ kind = "workflow" /\ inst[i].pc = "exists"
    /\ Goto(i, IF created[inst[i].t] > 0 THEN "keep"
               ELSE IF policy = "skip" THEN "count" ELSE "trigger")
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* CountRunningWorkflowRuns, an early exit with nothing held.
WfCount(i) ==
    /\ kind = "workflow" /\ inst[i].pc = "count"
    /\ Goto(i, IF AnyActive THEN "keepSkip" ELSE "trigger")
    /\ UNCHANGED <<kind, policy, now, claim, created, active, skipped, lock,
                   crashes, faults, overlapped>>

\* TriggerWorkflow -> CreateWorkflowRunBootstrap, one transaction: it locks the
\* workflow and counts, then inserts under the unique fire key. A refused count
\* is a skip; a refused key means the run is already there.
WfTrigger(i) ==
    /\ kind = "workflow" /\ inst[i].pc = "trigger"
    /\ LET t == inst[i].t IN
       IF CountInRunTx /\ policy = "skip" /\ AnyActive
       THEN /\ Goto(i, "keepSkip")
            /\ UNCHANGED <<created, active, overlapped>>
       ELSE IF UniqueFireKey /\ created[t] > 0
       THEN /\ Goto(i, "keep")
            /\ UNCHANGED <<created, active, overlapped>>
       ELSE /\ created' = [created EXCEPT ![t] = @ + 1]
            /\ active' = [active EXCEPT ![t] = @ + 1]
            /\ overlapped' = (overlapped \/ (policy = "skip" /\ AnyActive))
            /\ Goto(i, "keep")
    /\ UNCHANGED <<kind, policy, now, claim, skipped, lock, crashes, faults>>

\* decided(): KeepCronFire, which does not check who holds the claim.
WfKeep(i) ==
    /\ kind = "workflow" /\ inst[i].pc \in {"keep", "keepSkip"}
    /\ claim' = [claim EXCEPT ![inst[i].t] = KeptClaim]
    /\ skipped' = IF inst[i].pc = "keepSkip"
                  THEN skipped \cup {inst[i].t} ELSE skipped
    /\ Done(i, TRUE)
    /\ UNCHANGED <<kind, policy, now, created, active, lock, crashes, faults,
                   overlapped>>

---------------------------------------------------------------------------

JobStep(i) == JobClaim(i) \/ JobCount(i) \/ JobLock(i) \/ JobCommit(i)
WfStep(i) ==
    \/ WfClaim(i) \/ WfRefused(i) \/ WfExists(i) \/ WfCount(i)
    \/ WfTrigger(i) \/ WfKeep(i)

Next ==
    \/ Tick
    \/ \E i \in Instances :
          \/ Timer(i) \/ Reload(i) \/ Crash(i) \/ Restart(i) \/ Fault(i)
          \/ JobStep(i) \/ WfStep(i)
    \/ \E t \in FireTimes : Finish(t)

Fairness ==
    /\ WF_vars(Tick)
    /\ \A i \in Instances :
          /\ WF_vars(Restart(i))
          /\ WF_vars(Reload(i))
          /\ WF_vars(JobStep(i))
          /\ WF_vars(WfStep(i))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
(* The promises. *)

\* "Each scheduled time creates at most one run."
AtMostOneRunPerFire == \A t \in FireTimes : created[t] <= 1

\* A job run never exists without the claim that was committed with it.
JobRunHasClaim ==
    kind = "job" => \A t \in FireTimes : created[t] > 0 => claim[t].state = "kept"

\* skip: no run is created while another run of the schedule is active.
SkipHolds == ~overlapped

\* cancel_running: the new run replaces the active ones.
CancelRunningHolds ==
    policy = "cancel_running" =>
        Cardinality({t \in FireTimes : active[t] > 0}) <= 1

\* After downtime the latest due time gets its run (or the overlap policy
\* decides against it).
LatestFireDecided ==
    <>[](created[LastFire] > 0 \/ LastFire \in skipped)

=============================================================================
