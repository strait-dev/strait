----------------------------- MODULE Schedules -----------------------------
(* One schedule fired by one leader from a durable row. The row holds        *)
(* next_fire_at (`at`, when to look next) and pending_since (`since`, set    *)
(* when a fire was put off); every scheduled time at or after the row's      *)
(* watermark is undecided. Time is counted in minutes: the schedule is due   *)
(* at minutes 1..LastFire and then not again for a long time. Leadership can *)
(* be lost while a pass is under way, so two processes can work at once.     *)
(* See README.md for what each action stands for.                            *)
EXTENDS Naturals

CONSTANTS
    Instances,       \* scheduler processes
    Kinds,           \* subset of {"job", "pipeline"}
    Policies,        \* subset of {"allow", "skip", "cancel_running"}
    LastFire,        \* the schedule is due at minutes 1..LastFire
    Lease,           \* cronPipelineFireLease, in minutes
    MaxCrashes,      \* processes that die, and later start again
    MaxFaults,       \* fires that end in a transient error
    MaxDrops,        \* leader sessions lost while the process keeps working
    MaxEdits,        \* edits of the job or pipeline that leave its schedule alone
    \* Guards of the code. A configuration that turns one off is a mutation.
    AdvanceInFireTx, \* a job's next_fire_at commits with its run
    AdvanceAfterRun, \* a pipeline's next_fire_at moves only once decided
    ClaimKey,        \* a fire claims its fire key
    KeepWatermark,   \* a put-off fire keeps pending_since
    UniqueFireKey,   \* one cron pipeline run per fire key
    EditKeepsMissed  \* a missed time is not compared with the last edit

VARIABLES
    kind, policy,    \* chosen once
    now,             \* minutes passed, capped at MaxClock
    row,             \* the schedules row, as committed
    rowLock,         \* SELECT ... FOR UPDATE of the row
    leaderLock,      \* the leader's session advisory lock
    claim,           \* idempotency_keys row of each fire time
    created,         \* runs ever created for each fire time
    active,          \* of those, how many are not finished
    skipped,         \* fire times decided without a run (overlap skip)
    inst,            \* each process
    crashes, faults, drops,
    edits,           \* edits so far
    editedAt,        \* updated_at of the job or pipeline
    overlapped       \* history: skip created a run beside an active one

vars == <<kind, policy, now, row, rowLock, leaderLock, claim, created, active,
          skipped, inst, crashes, faults, drops, edits, editedAt, overlapped>>

edit == <<edits, editedAt>>

FireTimes == 1..LastFire
MaxClock == LastFire + Lease + 1
Never == MaxClock + 1      \* the next fire after the last due minute
None == MaxClock + 2       \* pending_since is NULL
NoOne == "noone"

Min(a, b) == IF a < b THEN a ELSE b

\* cronLastDue: the latest scheduled time at or before t, 0 for none.
LastDue(t) == Min(t, LastFire)
\* schedule.Next(t)
NextAfter(t) == IF t < LastFire THEN t + 1 ELSE Never

Watermark(r) == IF r.since = None THEN r.at ELSE r.since

PCs == {"idle", "advance", "claim", "count", "commit",
        "wfClaim", "refused", "exists", "wfCount", "trigger", "keep",
        "keepSkip", "wfAdvance", "defer"}

FreeClaim == [state |-> "free", owner |-> NoOne, left |-> 0]
KeptClaim == [state |-> "kept", owner |-> NoOne, left |-> 0]

\* What a process holds in memory about the pass it is making: the row as it
\* read it, the fire time it planned and the time it will move the row to.
NoPass == [pc |-> "idle", t |-> 0, seenAt |-> 0, mark |-> 0, nxt |-> 0]

Idle(up) == [up |-> up, leads |-> FALSE, pass |-> NoPass]

TypeOK ==
    /\ kind \in Kinds
    /\ policy \in Policies
    /\ now \in 0..MaxClock
    /\ row \in [at : 0..Never, since : (0..Never) \cup {None}]
    /\ rowLock \in Instances \cup {NoOne}
    /\ leaderLock \in Instances \cup {NoOne}
    /\ claim \in [FireTimes -> [state : {"free", "tx", "leased", "kept"},
                                owner : Instances \cup {NoOne},
                                left : 0..Lease]]
    /\ created \in [FireTimes -> 0..3]
    /\ active \in [FireTimes -> 0..3]
    /\ skipped \subseteq FireTimes
    /\ inst \in [Instances -> [up : BOOLEAN, leads : BOOLEAN,
                               pass : [pc : PCs, t : 0..LastFire,
                                       seenAt : 0..Never,
                                       mark : 0..Never,
                                       nxt : 0..Never]]]
    /\ crashes \in 0..MaxCrashes
    /\ faults \in 0..MaxFaults
    /\ drops \in 0..MaxDrops
    /\ edits \in 0..MaxEdits
    /\ editedAt \in 0..MaxClock
    /\ overlapped \in BOOLEAN

\* Either the schedule was just armed (the trigger wrote next_fire_at = its
\* activation time), or the migration backfilled a schedule whose first time the
\* old per-node cron had already fired.
Init ==
    /\ kind \in Kinds
    /\ policy \in Policies
    /\ kind = "pipeline" => policy # "cancel_running"
    /\ \E backfilled \in BOOLEAN :
         /\ now = IF backfilled THEN 1 ELSE 0
         /\ claim = [t \in FireTimes |->
                       IF backfilled /\ t = 1 THEN KeptClaim ELSE FreeClaim]
         /\ created = [t \in FireTimes |-> IF backfilled /\ t = 1 THEN 1 ELSE 0]
         /\ active = [t \in FireTimes |-> IF backfilled /\ t = 1 THEN 1 ELSE 0]
    /\ row = [at |-> 0, since |-> None]
    /\ rowLock = NoOne
    /\ leaderLock = NoOne
    /\ skipped = {}
    /\ inst = [i \in Instances |-> Idle(TRUE)]
    /\ crashes = 0
    /\ faults = 0
    /\ drops = 0
    /\ edits = 0
    /\ editedAt = 0
    /\ overlapped = FALSE

AnyActive == \E t \in FireTimes : active[t] > 0

Pass(i) == inst[i].pass
At(i, pc) == inst[i].up /\ Pass(i).pc = pc
Goto(i, pc) == inst' = [inst EXCEPT ![i].pass.pc = pc]
Done(i) == inst' = [inst EXCEPT ![i].pass = NoPass]

Unlock(i) == rowLock' = IF rowLock = i THEN NoOne ELSE rowLock

\* The row as a fire of this pass leaves it.
Advanced(i) == [at |-> Pass(i).nxt, since |-> None]

---------------------------------------------------------------------------
(* Time, processes and leadership. *)

Tick ==
    /\ now < MaxClock \/ \E t \in FireTimes : claim[t].left > 0
    /\ now' = Min(now + 1, MaxClock)
    /\ claim' = [t \in FireTimes |->
                   IF claim[t].left > 0
                   THEN [claim[t] EXCEPT !.left = @ - 1]
                   ELSE claim[t]]
    /\ UNCHANGED <<kind, policy, row, rowLock, leaderLock, created, active,
                   skipped, inst, crashes, faults, drops, overlapped>>

\* pg_try_advisory_lock(cronLeaderLockID)
Acquire(i) ==
    /\ inst[i].up /\ ~inst[i].leads /\ leaderLock = NoOne
    /\ leaderLock' = i
    /\ inst' = [inst EXCEPT ![i].leads = TRUE]
    /\ UNCHANGED <<kind, policy, now, row, rowLock, claim, created, active,
                   skipped, crashes, faults, drops, overlapped>>

\* The server ends the leader's session. The process does not notice until its
\* term ends, and finishes the pass it is making.
Drop(i) ==
    /\ leaderLock = i /\ drops < MaxDrops
    /\ drops' = drops + 1
    /\ leaderLock' = NoOne
    /\ UNCHANGED <<kind, policy, now, row, rowLock, claim, created, active,
                   skipped, inst, crashes, faults, overlapped>>

\* A term ends between passes, once the process has lost its session.
EndTerm(i) ==
    /\ inst[i].leads /\ Pass(i).pc = "idle" /\ leaderLock # i
    /\ inst' = [inst EXCEPT ![i].leads = FALSE]
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* What the database does when a pass's transaction ends badly.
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
    /\ leaderLock' = IF leaderLock = i THEN NoOne ELSE leaderLock
    /\ UNCHANGED <<kind, policy, now, row, created, active, skipped, faults,
                   drops, overlapped>>

Restart(i) ==
    /\ ~inst[i].up
    /\ inst' = [inst EXCEPT ![i] = Idle(TRUE)]
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* A database or engine call of a fire returns an error. A job fire rolls back;
\* the process then puts the schedule off.
Fault(i) ==
    /\ inst[i].up /\ Pass(i).pc \notin {"idle", "defer"} /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ Goto(i, "defer")
    /\ RolledBack(i)
    /\ Unlock(i)
    /\ UNCHANGED <<kind, policy, now, row, leaderLock, created, active,
                   skipped, crashes, drops, overlapped>>

\* DeferSchedule: a compare-and-set on next_fire_at as the pass read it, so a
\* row another process moved is left alone.
Defer(i) ==
    /\ At(i, "defer")
    /\ rowLock = NoOne
    /\ row' = IF row.at = Pass(i).seenAt
              THEN [at |-> Min(Min(now + 1, MaxClock), Pass(i).nxt),
                    since |-> IF KeepWatermark THEN Pass(i).mark ELSE None]
              ELSE row
    /\ Done(i)
    /\ UNCHANGED <<kind, policy, now, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

Finish(t) ==
    /\ active[t] > 0
    /\ active' = [active EXCEPT ![t] = @ - 1]
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   skipped, inst, crashes, faults, drops, overlapped>>

\* UpdateJob or UpdatePipeline with the cron, the time zone, the pause and the
\* enabled state unchanged: updated_at moves and the arm trigger does nothing.
Edit ==
    /\ edits < MaxEdits
    /\ edits' = edits + 1
    /\ editedAt' = now
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, inst, crashes, faults, drops, overlapped>>

---------------------------------------------------------------------------
(* Taking a due row: TakeDueSchedules and planSchedule. *)

Take(i) ==
    /\ inst[i].up /\ inst[i].leads /\ Pass(i).pc = "idle"
    /\ rowLock = NoOne
    /\ row.at <= now /\ row.at < Never
    /\ LET t    == LastDue(now)
           mark == Watermark(row)
           nxt  == NextAfter(now)
           pass == [pc |-> "idle", t |-> t, seenAt |-> row.at,
                    mark |-> mark, nxt |-> nxt]
           \* The mutation drops a time that is late and not after the last edit.
           stale == ~EditKeepsMissed /\ t < now /\ t <= editedAt
       IN IF t = 0 \/ t < mark \/ stale
          THEN \* nothing to fire: only the next time is written
               /\ row' = [at |-> nxt, since |-> None]
               /\ UNCHANGED <<inst, rowLock>>
          ELSE IF kind = "job"
          THEN /\ rowLock' = i
               /\ inst' = [inst EXCEPT ![i].pass = [pass EXCEPT !.pc = "advance"]]
               /\ UNCHANGED row
          ELSE \* the batch transaction commits before any pipeline is started
               /\ row' = IF AdvanceAfterRun THEN row
                         ELSE [at |-> nxt, since |-> None]
               /\ inst' = [inst EXCEPT ![i].pass = [pass EXCEPT !.pc = "wfClaim"]]
               /\ UNCHANGED rowLock
    /\ UNCHANGED <<kind, policy, now, leaderLock, claim, created, active,
                   skipped, crashes, faults, drops, overlapped>>

---------------------------------------------------------------------------
(* A job fire: advance, claim, check and create in one transaction. *)

\* UPDATE schedules SET next_fire_at. Seen by others only at COMMIT; the
\* mutation commits it on its own, ahead of the run.
Advance(i) ==
    /\ kind = "job" /\ At(i, "advance")
    /\ IF AdvanceInFireTx
       THEN UNCHANGED <<row, rowLock>>
       ELSE row' = Advanced(i) /\ Unlock(i)
    /\ Goto(i, "claim")
    /\ UNCHANGED <<kind, policy, now, leaderLock, claim, created, active,
                   skipped, crashes, faults, drops, overlapped>>

CommitRow(i) ==
    IF AdvanceInFireTx
    THEN row' = Advanced(i) /\ Unlock(i)
    ELSE UNCHANGED <<row, rowLock>>

\* ClaimCronFires. A claim held by an open transaction blocks the insert.
JobClaim(i) ==
    /\ kind = "job" /\ At(i, "claim")
    /\ LET t == Pass(i).t IN
       \/ /\ ~ClaimKey \/ claim[t].state = "free"
          /\ claim' = [claim EXCEPT ![t] =
                         IF ClaimKey
                         THEN [state |-> "tx", owner |-> i, left |-> 0]
                         ELSE @]
          /\ Goto(i, IF policy = "skip" THEN "count" ELSE "commit")
          /\ UNCHANGED <<row, rowLock>>
       \/ /\ ClaimKey /\ claim[t].state = "kept"      \* already decided
          /\ CommitRow(i)
          /\ Done(i)
          /\ UNCHANGED claim
    /\ UNCHANGED <<kind, policy, now, leaderLock, created, active, skipped,
                   crashes, faults, drops, overlapped>>

\* The skip policy. A skip commits the claim with the advanced row.
JobCount(i) ==
    /\ kind = "job" /\ At(i, "count")
    /\ IF AnyActive
       THEN /\ claim' = [claim EXCEPT ![Pass(i).t] = KeptClaim]
            /\ skipped' = skipped \cup {Pass(i).t}
            /\ CommitRow(i)
            /\ Done(i)
       ELSE /\ Goto(i, "commit")
            /\ UNCHANGED <<claim, skipped, row, rowLock>>
    /\ UNCHANGED <<kind, policy, now, leaderLock, created, active, crashes,
                   faults, drops, overlapped>>

\* The run insert, the cancel_running cancel, and COMMIT.
JobCommit(i) ==
    /\ kind = "job" /\ At(i, "commit")
    /\ LET t == Pass(i).t IN
       /\ created' = [created EXCEPT ![t] = @ + 1]
       /\ active' = IF policy = "cancel_running"
                    THEN [u \in FireTimes |-> IF u = t THEN 1 ELSE 0]
                    ELSE [active EXCEPT ![t] = @ + 1]
       /\ claim' = [claim EXCEPT ![t] = KeptClaim]
    /\ overlapped' = (overlapped \/ (policy = "skip" /\ AnyActive))
    /\ CommitRow(i)
    /\ Done(i)
    /\ UNCHANGED <<kind, policy, now, leaderLock, skipped, crashes, faults,
                   drops>>

---------------------------------------------------------------------------
(* A pipeline fire: its run is created in a transaction of its own. *)

\* TryAcquireCronFire with the short lease.
WfClaim(i) ==
    /\ kind = "pipeline" /\ At(i, "wfClaim")
    /\ LET t == Pass(i).t IN
       IF ~ClaimKey
       THEN Goto(i, "exists") /\ UNCHANGED claim
       ELSE IF claim[t].state = "free"
               \/ (claim[t].state = "leased" /\ claim[t].left = 0)
       THEN /\ claim' = [claim EXCEPT ![t] =
                           [state |-> "leased", owner |-> i, left |-> Lease]]
            /\ Goto(i, "exists")
       ELSE /\ Goto(i, "refused")
            /\ UNCHANGED claim
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* A refused claim is decided only when the run exists; otherwise the schedule
\* is put off and asked about again.
WfRefused(i) ==
    /\ kind = "pipeline" /\ At(i, "refused")
    /\ Goto(i, IF created[Pass(i).t] > 0 \/ Pass(i).t \in skipped
               THEN "wfAdvance" ELSE "defer")
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* GetCronFireRunID
WfExists(i) ==
    /\ kind = "pipeline" /\ At(i, "exists")
    /\ Goto(i, IF created[Pass(i).t] > 0 THEN "keep"
               ELSE IF policy = "skip" THEN "wfCount" ELSE "trigger")
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* CountRunningPipelineRuns, an early exit with nothing held.
WfCount(i) ==
    /\ kind = "pipeline" /\ At(i, "wfCount")
    /\ Goto(i, IF AnyActive THEN "keepSkip" ELSE "trigger")
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

\* TriggerLoadedPipeline -> CreatePipelineRunBootstrap, one transaction: it locks the
\* pipeline and counts, then inserts under the unique fire key.
WfTrigger(i) ==
    /\ kind = "pipeline" /\ At(i, "trigger")
    /\ LET t == Pass(i).t IN
       IF policy = "skip" /\ AnyActive
       THEN /\ Goto(i, "keepSkip")
            /\ UNCHANGED <<created, active, overlapped>>
       ELSE IF UniqueFireKey /\ created[t] > 0
       THEN /\ Goto(i, "keep")
            /\ UNCHANGED <<created, active, overlapped>>
       ELSE /\ created' = [created EXCEPT ![t] = @ + 1]
            /\ active' = [active EXCEPT ![t] = @ + 1]
            /\ overlapped' = (overlapped \/ (policy = "skip" /\ AnyActive))
            /\ Goto(i, "keep")
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, claim, skipped,
                   crashes, faults, drops>>

\* KeepCronFire
WfKeep(i) ==
    /\ kind = "pipeline" /\ (At(i, "keep") \/ At(i, "keepSkip"))
    /\ claim' = IF ClaimKey
                THEN [claim EXCEPT ![Pass(i).t] = KeptClaim]
                ELSE claim
    /\ skipped' = IF Pass(i).pc = "keepSkip"
                  THEN skipped \cup {Pass(i).t} ELSE skipped
    /\ Goto(i, "wfAdvance")
    /\ UNCHANGED <<kind, policy, now, row, rowLock, leaderLock, created,
                   active, crashes, faults, drops, overlapped>>

\* AdvanceSchedules: the same compare-and-set as Defer.
WfAdvance(i) ==
    /\ kind = "pipeline" /\ At(i, "wfAdvance")
    /\ rowLock = NoOne
    /\ row' = IF AdvanceAfterRun /\ row.at = Pass(i).seenAt
              THEN Advanced(i) ELSE row
    /\ Done(i)
    /\ UNCHANGED <<kind, policy, now, rowLock, leaderLock, claim, created,
                   active, skipped, crashes, faults, drops, overlapped>>

---------------------------------------------------------------------------

JobStep(i) == Advance(i) \/ JobClaim(i) \/ JobCount(i) \/ JobCommit(i)
WfStep(i) ==
    \/ WfClaim(i) \/ WfRefused(i) \/ WfExists(i) \/ WfCount(i)
    \/ WfTrigger(i) \/ WfKeep(i) \/ WfAdvance(i)

Next ==
    \/ Edit
    \/ /\ UNCHANGED edit
       /\ \/ Tick
          \/ \E i \in Instances :
                \/ Acquire(i) \/ Drop(i) \/ EndTerm(i) \/ Crash(i) \/ Restart(i)
                \/ Fault(i) \/ Defer(i) \/ Take(i) \/ JobStep(i) \/ WfStep(i)
          \/ \E t \in FireTimes : Finish(t)

Fairness ==
    /\ WF_vars(Tick /\ UNCHANGED edit)
    /\ \A i \in Instances :
          /\ WF_vars(Restart(i) /\ UNCHANGED edit)
          /\ SF_vars(Acquire(i) /\ UNCHANGED edit)
          /\ WF_vars(EndTerm(i) /\ UNCHANGED edit)
          /\ SF_vars(Take(i) /\ UNCHANGED edit)
          /\ WF_vars(Defer(i) /\ UNCHANGED edit)
          /\ WF_vars(JobStep(i) /\ UNCHANGED edit)
          /\ WF_vars(WfStep(i) /\ UNCHANGED edit)

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
(* The promises. *)

\* "Each scheduled time creates at most one run."
AtMostOneRunPerFire == \A t \in FireTimes : created[t] <= 1

\* A job run never exists without the claim that was committed with it.
JobRunHasClaim ==
    kind = "job" => \A t \in FireTimes : created[t] > 0 => claim[t].state = "kept"

\* A scheduled time is never lost: until the latest one is decided, the durable
\* row still holds it, so any process that comes to lead picks it up.
NeverLost ==
    now >= 1 =>
        LET t == LastDue(now) IN
        created[t] > 0 \/ t \in skipped \/ Watermark(row) <= t

\* skip: no run is created while another run of the schedule is active.
SkipHolds == ~overlapped

\* cancel_running: the new run replaces the active ones.
CancelRunningHolds ==
    policy = "cancel_running" =>
        \A t, u \in FireTimes : active[t] > 0 /\ active[u] > 0 => t = u

\* After downtime the latest due time gets its run (or the overlap policy
\* decides against it).
LatestFireDecided ==
    <>[](created[LastFire] > 0 \/ LastFire \in skipped)

=============================================================================
