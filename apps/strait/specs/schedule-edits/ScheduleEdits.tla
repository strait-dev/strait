--------------------------- MODULE ScheduleEdits ---------------------------
(* One schedule that is changed, paused, resumed, deleted and made again, or *)
(* whose target is turned off and on, while leaders fire it. Each of these   *)
(* is one transaction that ends in an answer to the caller. Time is counted  *)
(* in minutes. Leadership can be lost while a pass is under way, so two      *)
(* processes can work on the schedule at once.                               *)
(* See README.md for what each action stands for.                            *)
EXTENDS Naturals

CONSTANTS
    Instances,    \* scheduler processes
    Kinds,        \* subset of {"inline", "split"}: job, or pipeline and workflow
    MaxClock,     \* the clock stops here
    MaxOps,       \* answered operations on the schedule or its target
    MaxCrashes,   \* processes that die, and later start again
    MaxFaults,    \* fires that end in a transient error
    MaxDrops,     \* leader sessions lost while the process keeps working
    \* Guards of the code. A configuration that turns one off is a mutation.
    FenceRun,     \* the transaction that creates a run checks the row again
    MoveIsCAS,    \* a move leaves a row alone that changed since it was read
    ClaimKey,     \* a fire claims its fire key
    ChangeArms,   \* a new cron expression moves the watermark to now
    ResumeArms,   \* a resume moves the watermark to now
    TargetArms    \* turning the target off or on moves the watermark to now

VARIABLES
    kind,         \* chosen once
    now,
    row,          \* the schedules row, as committed
    on,           \* the target is enabled, not paused and not archived
    lock,         \* the process whose transaction holds the row, or "noone"
    leader,       \* who holds the leader's session lock
    claim,        \* the fire key of each time: free, leased or kept
    created,      \* runs ever created for each time
    refused,      \* times decided without a run
    inst,         \* each process: up, leads, and the pass it is making
    armedAt,      \* history: when the watermark was last moved to now
    late,         \* history: a run was created against an answered operation
    replayed,     \* history: a run was created for a time before armedAt
    ops, crashes, faults, drops

vars == <<kind, now, row, on, lock, leader, claim, created, refused, inst,
          armedAt, late, replayed, ops, crashes, faults, drops>>

budget == <<ops, crashes, faults, drops>>
history == <<armedAt, late, replayed>>

\* A definition is the set of minutes it is due at.
Defs == {{1, 2}, {2, 3}}
Times == 1..3
Never == MaxClock + 1
None == MaxClock + 2
NoOne == "noone"

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

\* cronLastDue, 0 for none
LastDue(def, t) == LET s == {x \in def : x <= t} IN IF s = {} THEN 0 ELSE Max(s)
\* schedule.Next
NextAfter(def, t) == LET s == {x \in def : x > t} IN IF s = {} THEN Never ELSE Min(s)

Watermark(r) == IF r.since = None THEN r.at ELSE r.since

NoPass == [pc |-> "idle", def |-> {1, 2}, t |-> 0, at |-> 0, arm |-> 0,
           mark |-> 0, nxt |-> 0, on |-> TRUE]
PCs == {"idle", "commit", "claim", "asked", "trigger", "keep", "advance", "defer"}

TypeOK ==
    /\ kind \in Kinds
    /\ now \in 0..MaxClock
    /\ row \in [exists : BOOLEAN, paused : BOOLEAN, def : Defs, at : 0..Never,
                since : (0..Never) \cup {None}, arm : 0..MaxOps]
    /\ on \in BOOLEAN
    /\ lock \in Instances \cup {NoOne}
    /\ leader \in Instances \cup {NoOne}
    /\ claim \in [Times -> {"free", "leased", "kept"}]
    /\ created \in [Times -> 0..3]
    /\ refused \subseteq Times
    /\ inst \in [Instances -> [up : BOOLEAN, leads : BOOLEAN,
         pass : [pc : PCs, def : Defs, t : 0..3, at : 0..Never, arm : 0..MaxOps,
                 mark : 0..Never, nxt : 0..Never, on : BOOLEAN]]]
    /\ armedAt \in 0..MaxClock
    /\ late \in BOOLEAN /\ replayed \in BOOLEAN
    /\ ops \in 0..MaxOps /\ crashes \in 0..MaxCrashes
    /\ faults \in 0..MaxFaults /\ drops \in 0..MaxDrops

Init ==
    /\ kind \in Kinds
    /\ now = 0
    /\ row = [exists |-> TRUE, paused |-> FALSE, def |-> {1, 2}, at |-> 0,
              since |-> None, arm |-> 0]
    /\ on = TRUE
    /\ lock = NoOne /\ leader = NoOne
    /\ claim = [t \in Times |-> "free"]
    /\ created = [t \in Times |-> 0]
    /\ refused = {}
    /\ inst = [i \in Instances |-> [up |-> TRUE, leads |-> FALSE, pass |-> NoPass]]
    /\ armedAt = 0 /\ late = FALSE /\ replayed = FALSE
    /\ ops = 0 /\ crashes = 0 /\ faults = 0 /\ drops = 0

Pass(i) == inst[i].pass
At(i, pc) == inst[i].up /\ Pass(i).pc = pc
Goto(i, pc) == inst' = [inst EXCEPT ![i].pass.pc = pc]
Done(i) == inst' = [inst EXCEPT ![i].pass = NoPass]
Unlock(i) == lock' = IF lock = i THEN NoOne ELSE lock

---------------------------------------------------------------------------
(* Time, processes and leadership. *)

Tick ==
    /\ now < MaxClock
    /\ now' = now + 1
    /\ UNCHANGED <<kind, row, on, lock, leader, claim, created, refused, inst,
                   history, budget>>

\* The short lease of a split fire runs out. Nothing is said about when.
Expire(t) ==
    /\ claim[t] = "leased"
    /\ claim' = [claim EXCEPT ![t] = "free"]
    /\ UNCHANGED <<kind, now, row, on, lock, leader, created, refused, inst,
                   history, budget>>

Acquire(i) ==
    /\ inst[i].up /\ ~inst[i].leads /\ leader = NoOne
    /\ leader' = i
    /\ inst' = [inst EXCEPT ![i].leads = TRUE]
    /\ UNCHANGED <<kind, now, row, on, lock, claim, created, refused, history,
                   budget>>

\* The server ends the leader's session. The process finishes its pass.
Drop(i) ==
    /\ leader = i /\ drops < MaxDrops
    /\ drops' = drops + 1
    /\ leader' = NoOne
    /\ UNCHANGED <<kind, now, row, on, lock, claim, created, refused, inst,
                   history, ops, crashes, faults>>

EndTerm(i) ==
    /\ inst[i].leads /\ Pass(i).pc = "idle" /\ leader # i
    /\ inst' = [inst EXCEPT ![i].leads = FALSE]
    /\ UNCHANGED <<kind, now, row, on, lock, leader, claim, created, refused,
                   history, budget>>

Crash(i) ==
    /\ inst[i].up /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ inst' = [inst EXCEPT ![i] = [up |-> FALSE, leads |-> FALSE, pass |-> NoPass]]
    /\ Unlock(i)
    /\ leader' = IF leader = i THEN NoOne ELSE leader
    /\ UNCHANGED <<kind, now, row, on, claim, created, refused, history, ops,
                   faults, drops>>

Restart(i) ==
    /\ ~inst[i].up
    /\ inst' = [inst EXCEPT ![i].up = TRUE]
    /\ UNCHANGED <<kind, now, row, on, lock, leader, claim, created, refused,
                   history, budget>>

\* A call of the fire fails: its transaction rolls back, and the process puts
\* the schedule off.
Fault(i) ==
    /\ inst[i].up /\ Pass(i).pc \notin {"idle", "defer"} /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ Goto(i, "defer")
    /\ Unlock(i)
    /\ UNCHANGED <<kind, now, row, on, leader, claim, created, refused, history,
                   ops, crashes, drops>>

---------------------------------------------------------------------------
(* Operations with an answer. Each waits for a transaction that holds the    *)
(* row, and is over when it commits.                                         *)

Operate(r, o, arms) ==
    /\ ops < MaxOps /\ lock = NoOne
    /\ ops' = ops + 1
    /\ row' = IF arms
              THEN [r EXCEPT !.at = IF r.paused THEN Never ELSE now,
                             !.since = None, !.arm = ops + 1]
              ELSE r
    /\ on' = o
    /\ armedAt' = now
    /\ UNCHANGED <<kind, now, lock, leader, claim, created, refused, inst, late,
                   replayed, crashes, faults, drops>>

Change ==
    /\ row.exists
    /\ \E d \in Defs \ {row.def} :
         Operate([row EXCEPT !.def = d], on, ChangeArms \/ row.paused)

Pause ==
    /\ row.exists /\ ~row.paused
    /\ IF ResumeArms
       THEN Operate([row EXCEPT !.paused = TRUE], on, TRUE)
       ELSE Operate([row EXCEPT !.paused = TRUE, !.arm = ops + 1], on, FALSE)

Resume ==
    /\ row.exists /\ row.paused
    /\ Operate([row EXCEPT !.paused = FALSE, !.arm = ops + 1], on, ResumeArms)

Delete == row.exists /\ Operate([row EXCEPT !.exists = FALSE, !.arm = ops + 1], on, FALSE)

\* The default schedule of a target takes the same id when it is made again.
Remake ==
    /\ ~row.exists
    /\ Operate([row EXCEPT !.exists = TRUE, !.paused = FALSE], on, TRUE)

\* Enable, disable, pause, resume, archive of the job, pipeline or workflow.
Target == row.exists /\ Operate(row, ~on, TargetArms /\ ~row.paused)

Op == Change \/ Pause \/ Resume \/ Delete \/ Remake \/ Target

---------------------------------------------------------------------------
(* A pass. *)

Same(i) == row.exists /\ row.at = Pass(i).at /\ row.arm = Pass(i).arm

\* The row as a decided fire leaves it.
Moved(i, at, since) ==
    IF Same(i) \/ (~MoveIsCAS /\ row.exists)
    THEN [row EXCEPT !.at = at, !.since = since]
    ELSE row

\* TakeDueSchedules and planSchedule.
Take(i) ==
    /\ inst[i].up /\ inst[i].leads /\ Pass(i).pc = "idle" /\ lock = NoOne
    /\ row.exists /\ ~row.paused /\ row.at <= now
    /\ LET t == LastDue(row.def, now)
           nxt == NextAfter(row.def, now)
           pass == [pc |-> IF kind = "inline" THEN "commit" ELSE "claim",
                    def |-> row.def, t |-> t, at |-> row.at, arm |-> row.arm,
                    mark |-> Watermark(row), nxt |-> nxt, on |-> on]
       IN IF t = 0 \/ t < Watermark(row)
          THEN /\ row' = [row EXCEPT !.at = nxt, !.since = None]
               /\ UNCHANGED <<inst, lock, refused>>
          ELSE IF ~on    \* the target is off: the time is refused
          THEN /\ row' = [row EXCEPT !.at = nxt, !.since = None]
               /\ refused' = refused \cup {t}
               /\ UNCHANGED <<inst, lock>>
          ELSE /\ inst' = [inst EXCEPT ![i].pass = pass]
               /\ lock' = IF kind = "inline" THEN i ELSE lock
               /\ UNCHANGED <<row, refused>>
    /\ UNCHANGED <<kind, now, on, leader, claim, created, history, budget>>

Create(i) ==
    LET t == Pass(i).t IN
    /\ created' = [created EXCEPT ![t] = @ + 1]
    /\ late' = (late \/ ~row.exists \/ row.paused \/ ~on \/ t \notin row.def)
    /\ replayed' = (replayed \/ t < armedAt)

\* A job: claim, run and move commit together, under the row lock.
Commit(i) ==
    /\ At(i, "commit")
    /\ LET t == Pass(i).t IN
       IF ClaimKey /\ claim[t] = "kept"
       THEN UNCHANGED <<claim, created, late, replayed>>
       ELSE /\ Create(i)
            /\ claim' = [claim EXCEPT ![t] = "kept"]
    /\ row' = Moved(i, Pass(i).nxt, None)
    /\ Unlock(i)
    /\ Done(i)
    /\ UNCHANGED <<kind, now, on, leader, refused, armedAt, budget>>

\* A pipeline or workflow: the short claim.
Claim(i) ==
    /\ At(i, "claim")
    /\ LET t == Pass(i).t IN
       IF claim[t] = "free" \/ ~ClaimKey
       THEN claim' = [claim EXCEPT ![t] = "leased"] /\ Goto(i, "trigger")
       ELSE UNCHANGED claim /\ Goto(i, "asked")
    /\ UNCHANGED <<kind, now, row, on, lock, leader, created, refused, history,
                   budget>>

\* A refused claim is decided only when its run exists or the claim was kept.
Asked(i) ==
    /\ At(i, "asked")
    /\ Goto(i, IF claim[Pass(i).t] = "kept" \/ created[Pass(i).t] > 0
               THEN "advance" ELSE "defer")
    /\ UNCHANGED <<kind, now, row, on, lock, leader, claim, created, refused,
                   history, budget>>

\* The transaction of the engine that creates the run. It locks the target and
\* then the row FOR SHARE, so an operation is answered before it or after it.
Trigger(i) ==
    /\ At(i, "trigger")
    /\ IF FenceRun /\ (~Same(i) \/ ~on)
       THEN Goto(i, "defer") /\ UNCHANGED <<created, late, replayed>>
       ELSE /\ Goto(i, "keep")
            /\ IF created[Pass(i).t] > 0     \* one run per fire key
               THEN UNCHANGED <<created, late, replayed>>
               ELSE Create(i)
    /\ UNCHANGED <<kind, now, row, on, lock, leader, claim, refused, armedAt,
                   budget>>

Keep(i) ==
    /\ At(i, "keep")
    /\ claim' = [claim EXCEPT ![Pass(i).t] = "kept"]
    /\ Goto(i, "advance")
    /\ UNCHANGED <<kind, now, row, on, lock, leader, created, refused, history,
                   budget>>

Advance(i) ==
    /\ At(i, "advance") /\ lock = NoOne
    /\ row' = Moved(i, Pass(i).nxt, None)
    /\ Done(i)
    /\ UNCHANGED <<kind, now, on, lock, leader, claim, created, refused, history,
                   budget>>

Defer(i) ==
    /\ At(i, "defer") /\ lock = NoOne
    /\ row' = Moved(i, Min({now + 1, MaxClock, Pass(i).nxt}), Pass(i).mark)
    /\ Done(i)
    /\ UNCHANGED <<kind, now, on, lock, leader, claim, created, refused, history,
                   budget>>

Step(i) == Commit(i) \/ Claim(i) \/ Asked(i) \/ Trigger(i) \/ Keep(i)
           \/ Advance(i) \/ Defer(i)

Next ==
    \/ Tick \/ Op
    \/ \E t \in Times : Expire(t)
    \/ \E i \in Instances :
          \/ Acquire(i) \/ Drop(i) \/ EndTerm(i) \/ Crash(i) \/ Restart(i)
          \/ Fault(i) \/ Take(i) \/ Step(i)

Fairness ==
    /\ WF_vars(Tick)
    /\ \A t \in Times : WF_vars(Expire(t))
    /\ \A i \in Instances :
          /\ WF_vars(Restart(i)) /\ SF_vars(Acquire(i)) /\ WF_vars(EndTerm(i))
          /\ SF_vars(Take(i)) /\ WF_vars(Step(i))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
(* The promises. *)

\* Each time of the schedule gets at most one run.
AtMostOneRun == \A t \in Times : created[t] <= 1

\* Once a delete, a pause, a change or a disable is answered, no run is created
\* that it rules out.
NoFireAfterAnswer == ~late

\* A time that passed before the last answered operation is not fired after it.
NoReplay == ~replayed

Open == row.exists /\ ~row.paused
Decided(t) == created[t] > 0 \/ t \in refused

\* The latest due time since the watermark was last set is decided, or the row
\* still holds it for whoever leads next.
NeverLost ==
    Open => LET t == LastDue(row.def, now) IN
            (t > 0 /\ t >= armedAt) => (Decided(t) \/ Watermark(row) <= t)

\* The same for the time that comes next: the row asks to be looked at by then.
NeverLate ==
    Open => row.at <= NextAfter(row.def, now)

\* Once nothing changes any more, the latest due time is decided.
Settles ==
    <>[](Open => LET t == LastDue(row.def, now) IN
                 (t > 0 /\ t >= armedAt) => Decided(t))

=============================================================================
