----------------------------- MODULE BundleApply -----------------------------
(***************************************************************************)
(* A bundle applied to a project while others write the same project:       *)
(* another apply, the single create, update and delete routes, and the     *)
(* promote and rollback of a deployment, which apply the bundle in its      *)
(* manifest; and the sweep of old deployments. README.md maps every action to code and lists the rules.       *)
(*                                                                         *)
(* A project holds a job and a pipeline whose steps run that job. Each is   *)
(* None, or a pair: the field a single update changes, and the rest of its  *)
(* definition. Every call is one shot: it is answered once.                 *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Applies,        \* the calls that apply a bundle: "a1" and "a2" whole ones, "a3" one that names the pipeline only
    Promotes,       \* the calls that promote a deployment: "up" the new one, "back" the old one (a rollback),
                    \* "side" the one of a second environment label
    Sweeps,         \* the passes that delete old deployments
    Singles,        \* the calls of the single routes; each picks its route and its resource
    \* The rules. Each Broken configuration turns one off.
    Locked,         \* the kinds of call that take the lock of the project before they write
    CompareUnderLock, \* an apply compares the checksum after it has the lock, in a statement of its own
    ChecksumHasFrom, \* the checksum covers what stands now, not only which resource is created or updated
    OneTx,          \* an apply writes all of its changes in one transaction
    PromoteOneTx,   \* the promote of a deployment and the apply of its bundle are one transaction
    EventInTx,      \* the event bundle.applied is written in the transaction of the apply
    ChecksCopy,     \* an update refuses, or reads again, when the row is not the one it read before the lock
    OneLabelAtATime, \* a promote refuses a bundle while another label has an active one
    LockFirst       \* a call takes the lock of the project before it locks a row

Kinds == {"create", "update", "delete", "apply", "promote", "sweep"}
Resources == {"job", "pipe"}
Order == <<"job", "pipe">>     \* DependencyOrder: a pipeline after the jobs it names
Whole == Applies \cup Promotes
Calls == Whole \cup Singles \cup Sweeps
Nobody == "nobody"

None == <<0, 0>>
\* What the bundle of a call says. A deployment is named by its bundle: 1 is the old one, 2 the new one.
BundleOf(c) == CASE c \in {"a1", "back"} -> 1 [] c = "a3" -> 3 [] c = "side" -> 6 [] OTHER -> 2
Deployments == {1, 2, 6}
Labels == {1, 2}
LabelOf(d) == IF d = 6 THEN 2 ELSE 1
Names(c) == IF c = "a3" THEN {"pipe"} ELSE Resources
Says(c) == <<BundleOf(c), BundleOf(c)>>

VARIABLES
    proj,      \* resource -> what is committed
    active,    \* environment label -> its promoted deployment, 0 for none
    names,     \* deployment -> the one it replaced when it was promoted, 0 for none: where its rollback goes to
    from,      \* deployment -> the one it replaced when a rollback went back to it, 0 for none
    gone,      \* the deployments that a sweep deleted
    look,      \* call of a sweep -> the deployments its statement chose
    applied,   \* the deployment whose bundle was applied last by a promote
    lockX,     \* who holds the lock of the project alone: an apply or a promote
    lockS,     \* who shares it: the single routes and the sweeps
    row,       \* resource -> who holds the lock of its row
    at,        \* call -> how far it is
    saw,       \* call of an apply -> what the dry run read, resource by resource
    plan,      \* call of an apply or a promote -> the resources its diff changes
    wrote,     \* ... and those it has written
    part,      \* ... and those that others can see already
    prev,      \* call of a promote -> the active deployment it found
    does,      \* single call -> [kind, res]
    copy,      \* single call -> the row it read before it took any lock
    said,      \* the applies whose event is written
    bad        \* promises that a step broke

vars == <<proj, active, applied, names, from, gone, look, lockX, lockS, row, at, saw, plan, wrote, part, prev, does, copy,
          said, bad>>
locks == <<lockX, lockS, row>>
deployed == <<names, from, gone, look>>
project == <<proj, active, applied, deployed>>
whole == <<saw, plan, wrote, part, prev, said>>
single == <<does, copy>>

Unread == <<9, 9>>
Over == {"done", "refused", "failed"}
KindOf(c) == IF c \in Applies THEN "apply" ELSE IF c \in Promotes THEN "promote"
             ELSE IF c \in Sweeps THEN "sweep" ELSE does[c].kind

Init ==
    \* An empty project, one that was written by hand, or one where deployment 1 was promoted.
    /\ \E p \in {[job |-> None, pipe |-> None], [job |-> <<4, 4>>, pipe |-> None], [job |-> <<4, 4>>, pipe |-> <<4, 4>>],
                 [job |-> <<1, 1>>, pipe |-> <<1, 1>>]} :
         /\ proj = p
         /\ applied = (IF p.job = <<1, 1>> THEN 1 ELSE 0) /\ active = [l \in Labels |-> IF l = 1 THEN applied ELSE 0]
    /\ names = [d \in Deployments |-> 0] /\ from = names /\ gone = {} /\ look = [c \in Sweeps |-> {}]
    /\ lockX = Nobody /\ lockS = {} /\ row = [r \in Resources |-> Nobody]
    /\ at = [c \in Calls |-> "new"]
    /\ saw = [c \in Applies |-> [r \in Resources |-> Unread]]
    /\ plan = [c \in Whole |-> {}] /\ wrote = plan /\ part = plan
    /\ prev = [c \in Promotes |-> 0]
    /\ does = [c \in Singles |-> [kind |-> "none", res |-> "job"]] /\ copy = [c \in Singles |-> None]
    /\ said = {} /\ bad = {}

Go(c, to) == at' = [at EXCEPT ![c] = to]
\* The end of a transaction lets go of the lock of the project and of every row.
Release(c) ==
    /\ lockX' = IF lockX = c THEN Nobody ELSE lockX
    /\ lockS' = lockS \ {c}
    /\ row' = [r \in Resources |-> IF row[r] = c THEN Nobody ELSE row[r]]

-----------------------------------------------------------------------------
\* An apply, and the promote of a deployment.

\* The dry run reads one resource after the other, with no lock and no common snapshot. The caller gets the diff.
See(c, r) ==
    /\ c \in Applies /\ at[c] = "new" /\ saw[c][r] = Unread
    /\ saw' = [saw EXCEPT ![c][r] = proj[r]]
    /\ IF \A q \in Resources \ {r} : saw[c][q] # Unread THEN Go(c, "seen") ELSE UNCHANGED at
    /\ UNCHANGED <<project, locks, plan, wrote, part, prev, said, single, bad>>

\* The diff of the bundle of c against state s: what changes, from what.
Changed(c, s) == {r \in Names(c) : s[r] # Says(c)}
Checksum(c, s) ==
    IF ChecksumHasFrom THEN {<<r, s[r]>> : r \in Changed(c, s)}
                       ELSE {<<r, s[r] = None>> : r \in Changed(c, s)}
\* A pipeline in the bundle runs a job of the bundle, or one that stands in the project.
JobsThere(c) == "job" \in Names(c) \/ proj.job # None

\* A promote finds its deployment, and no other label has an active bundle.
Promotable(c) ==
    /\ BundleOf(c) \notin gone
    /\ OneLabelAtATime => \A l \in Labels \ {LabelOf(BundleOf(c))} : active[l] = 0

Diff(c, next) ==
    /\ IF (c \in Applies => Checksum(c, proj) = Checksum(c, saw[c])) /\ (c \in Promotes => Promotable(c)) /\ JobsThere(c)
       THEN /\ plan' = [plan EXCEPT ![c] = Changed(c, proj)] /\ Go(c, next) /\ UNCHANGED locks
       ELSE /\ UNCHANGED plan /\ Go(c, "refused") /\ Release(c)
    /\ prev' = IF c \in Promotes THEN [prev EXCEPT ![c] = active[LabelOf(BundleOf(c))]] ELSE prev

Ready(c) == IF c \in Applies THEN "seen" ELSE "new"

\* Broken: the checksum is compared first, and the lock is taken after.
CompareEarly(c) ==
    /\ ~CompareUnderLock /\ at[c] = Ready(c) /\ Diff(c, "compared")
    /\ UNCHANGED <<project, saw, wrote, part, said, single, bad>>

\* The first statement of the transaction takes the lock of the project alone.
LockWhole(c) ==
    /\ at[c] = IF CompareUnderLock THEN Ready(c) ELSE "compared"
    /\ IF KindOf(c) \in Locked THEN lockX = Nobody /\ lockS = {} /\ lockX' = c ELSE UNCHANGED lockX
    /\ Go(c, IF CompareUnderLock THEN "locked" ELSE "writing")
    /\ UNCHANGED <<project, lockS, row, whole, single, bad>>

\* The next statement reads the project again and compares the checksum with the one the caller sent. A promote has no
\* checksum of a caller: it applies the manifest that was finalized.
Compare(c) ==
    /\ at[c] = "locked" /\ Diff(c, "writing")
    /\ IF PromoteOneTx \/ c \notin Promotes \/ at'[c] = "refused" THEN UNCHANGED project
       \* Broken: the promote commits on its own, and the bundle is applied after it.
       ELSE active' = [active EXCEPT ![LabelOf(BundleOf(c))] = BundleOf(c)] /\ UNCHANGED <<proj, applied, deployed>>
    /\ UNCHANGED <<saw, wrote, part, said, single, bad>>

\* One resource of the diff, in dependency order. The write locks its row, and waits for whoever has it.
Write(c, r) ==
    /\ at[c] = "writing" /\ r \in plan[c] \ wrote[c]
    /\ r = "pipe" => "job" \notin plan[c] \ wrote[c]
    /\ row[r] \in {Nobody, c}
    /\ wrote' = [wrote EXCEPT ![c] = @ \cup {r}]
    /\ IF OneTx THEN row' = [row EXCEPT ![r] = c] /\ UNCHANGED <<proj, part>>
                ELSE proj' = [proj EXCEPT ![r] = Says(c)] /\ part' = [part EXCEPT ![c] = @ \cup {r}] /\ UNCHANGED row
    /\ UNCHANGED <<active, applied, deployed, lockX, lockS, at, saw, plan, prev, said, single, bad>>

\* The commit. The promote writes the deployment rows, and the event and the audit entries are written, before it.
Commit(c) ==
    LET new == [r \in Resources |-> IF r \in plan[c] THEN Says(c) ELSE proj[r]]
        d == BundleOf(c)
    IN /\ at[c] = "writing" /\ wrote[c] = plan[c]
       /\ proj' = new
       \* A rollback keeps the name its deployment has, so that a chain of rollbacks goes on back.
       /\ IF c \in Promotes
          THEN /\ active' = [active EXCEPT ![LabelOf(d)] = d] /\ applied' = d
               /\ names' = IF c = "back" \/ prev[c] \in {0, d} THEN names ELSE [names EXCEPT ![d] = prev[c]]
               /\ from' = IF c # "back" \/ prev[c] \in {0, d} THEN from ELSE [from EXCEPT ![d] = prev[c]]
          ELSE UNCHANGED <<active, applied, names, from>>
       /\ UNCHANGED <<gone, look>>
       /\ said' = IF EventInTx THEN said \cup {c} ELSE said
       /\ bad' = bad
            \cup (IF OneTx /\ c \in Applies /\ \E r \in Names(c) : proj[r] # saw[c][r] THEN {"Unseen"} ELSE {})
            \cup (IF \E r \in Names(c) : new[r] # Says(c) THEN {"NotAll"} ELSE {})
            \cup (IF c \in Promotes /\ PromoteOneTx /\ prev[c] # active[LabelOf(d)] THEN {"Replaced"} ELSE {})
       /\ Go(c, "done") /\ Release(c)
       /\ UNCHANGED <<saw, plan, wrote, part, prev, single>>

\* Broken: the event in a transaction of its own after the commit. A kill in between leaves no event.
SayLater(c) ==
    /\ ~EventInTx /\ at[c] = "done" /\ c \notin said /\ said' = said \cup {c}
    /\ UNCHANGED <<project, locks, at, saw, plan, wrote, part, prev, single, bad>>

\* A check refuses one resource, a limit is reached, the database fails, or the process dies: the transaction is gone.
Fails(c) ==
    /\ at[c] \in {"compared", "locked", "writing"}
    /\ Go(c, "failed") /\ Release(c)
    /\ UNCHANGED <<project, whole, single, bad>>

-----------------------------------------------------------------------------
\* The single create, update and delete routes.

\* The handler reads the row, checks the request and changes its copy, all before any transaction.
Ask(c, k, r) ==
    /\ c \in Singles /\ at[c] = "new"
    /\ k = "update" => proj[r] # None
    /\ does' = [does EXCEPT ![c] = [kind |-> k, res |-> r]]
    /\ copy' = [copy EXCEPT ![c] = IF k = "update" THEN proj[r] ELSE None]
    /\ Go(c, "read")
    /\ UNCHANGED <<project, locks, whole, bad>>

\* The single routes share the lock, so they wait for an apply and not for each other.
Share(c) == IF KindOf(c) \in Locked THEN lockX = Nobody /\ lockS' = lockS \cup {c} ELSE UNCHANGED lockS

LockSingle(c) ==
    /\ c \in Singles /\ at[c] = (IF LockFirst THEN "read" ELSE "rows") /\ Share(c) /\ Go(c, "locked")
    /\ UNCHANGED <<project, lockX, row, whole, single, bad>>

\* A write of a pipeline locks the jobs its steps run (pipelineStepJobs), the delete of a job its row.
RowsFor(c) == IF does[c].res = "pipe" /\ does[c].kind # "delete" THEN Resources ELSE {does[c].res}
TakeRows(c) ==
    /\ \A r \in RowsFor(c) : row[r] \in {Nobody, c}
    /\ row' = [r \in Resources |-> IF r \in RowsFor(c) THEN c ELSE row[r]]

\* Broken: the row first, the lock of the project after it.
RowsEarly(c) ==
    /\ ~LockFirst /\ c \in Singles /\ at[c] = "read" /\ TakeRows(c) /\ Go(c, "rows")
    /\ UNCHANGED <<project, lockX, lockS, whole, single, bad>>

\* The statement that writes, with the checks it makes on the row it locked.
Allowed(c) ==
    LET r == does[c].res IN
    CASE does[c].kind = "create" -> proj[r] = None /\ (r = "pipe" => proj.job # None)
      [] does[c].kind = "update" -> proj[r] # None /\ (ChecksCopy => proj[r] = copy[c])
      [] OTHER -> proj[r] # None /\ (r = "job" => proj.pipe = None)      \* checkJobUnused

WriteSingle(c) ==
    /\ c \in Singles /\ at[c] = "locked" /\ TakeRows(c)
    /\ Go(c, "wrote")
    /\ UNCHANGED <<project, lockX, lockS, whole, single, bad>>

CommitSingle(c) ==
    LET r == does[c].res
        new == CASE does[c].kind = "create" -> <<5, 5>>
                 [] does[c].kind = "update" -> <<5, copy[c][2]>>
                 [] OTHER -> None
    IN /\ c \in Singles /\ at[c] = "wrote"
       /\ IF Allowed(c)
          THEN /\ proj' = [proj EXCEPT ![r] = new] /\ Go(c, "done")
               /\ bad' = IF does[c].kind = "update" /\ proj[r][2] # new[2] THEN bad \cup {"Overwrote"} ELSE bad
          ELSE UNCHANGED <<proj, bad>> /\ Go(c, "refused")
       /\ Release(c)
       /\ UNCHANGED <<active, applied, deployed, whole, single>>

-----------------------------------------------------------------------------
\* The sweep of old deployments. Every deployment here is old, so only what keeps one matters.

\* The active deployment of a label, the one its rollback goes to and the one a rollback took its place from.
Kept == UNION {IF active[l] = 0 THEN {} ELSE {active[l], names[active[l]], from[active[l]]} : l \in Labels}

LockSweep(c) ==
    /\ at[c] = "new" /\ Share(c) /\ Go(c, "locked")
    /\ UNCHANGED <<project, lockX, row, whole, single, bad>>

\* The statement chooses its rows from one snapshot.
Look(c) ==
    /\ at[c] = "locked" /\ look' = [look EXCEPT ![c] = Deployments \ (gone \cup Kept)] /\ Go(c, "looked")
    /\ UNCHANGED <<proj, active, applied, names, from, gone, locks, whole, single, bad>>

\* It waits for the rows a promote writes, and then looks again at the row itself, but not at the rows that name it.
Delete(c) ==
    LET D == look[c] \ {active[l] : l \in Labels}
        Left(f) == [d \in Deployments |-> IF f[d] \in D THEN 0 ELSE f[d]]
    IN /\ at[c] = "looked"
       /\ \A p \in Promotes : at[p] = "writing" => {BundleOf(p), prev[p]} \cap look[c] = {}
       /\ gone' = gone \cup D /\ names' = Left(names) /\ from' = Left(from)
       /\ bad' = IF D \cap Kept # {} THEN bad \cup {"Swept"} ELSE bad
       /\ Go(c, "done") /\ Release(c)
       /\ UNCHANGED <<proj, active, applied, look, whole, single>>

Work ==
    \/ \E c \in Whole :
         \/ \E r \in Resources : See(c, r) \/ Write(c, r)
         \/ CompareEarly(c) \/ LockWhole(c) \/ Compare(c) \/ Commit(c) \/ SayLater(c)
    \/ \E c \in Singles :
         \/ \E k \in {"create", "update", "delete"}, r \in Resources : Ask(c, k, r)
         \/ LockSingle(c) \/ RowsEarly(c) \/ WriteSingle(c) \/ CommitSingle(c)
    \/ \E c \in Sweeps : LockSweep(c) \/ Look(c) \/ Delete(c)
Next == Work \/ \E c \in Whole : Fails(c)

\* A call that can go on does. Nothing has to fail for another one to go on.
Spec == Init /\ [][Next]_vars /\ WF_vars(Work)

-----------------------------------------------------------------------------
Content == {None, <<1, 1>>, <<2, 2>>, <<3, 3>>, <<4, 4>>, <<5, 5>>, <<6, 6>>} \cup ({5} \X {1, 2, 3, 4, 6})
TypeOK ==
    /\ Locked \subseteq Kinds
    /\ proj \in [Resources -> Content] /\ active \in [Labels -> {0} \cup Deployments] /\ applied \in {0} \cup Deployments
    /\ names \in [Deployments -> {0} \cup Deployments] /\ from \in [Deployments -> {0} \cup Deployments]
    /\ gone \subseteq Deployments /\ \A c \in Sweeps : look[c] \subseteq Deployments
    /\ lockX \in Whole \cup {Nobody} /\ lockS \subseteq Singles \cup Sweeps /\ (lockX # Nobody => lockS = {})
    /\ row \in [Resources -> Calls \cup {Nobody}]
    /\ at \in [Calls -> {"new", "seen", "compared", "locked", "writing", "read", "rows", "wrote", "looked"} \cup Over]
    /\ \A c \in Whole : part[c] \subseteq wrote[c] /\ wrote[c] \subseteq plan[c] /\ plan[c] \subseteq Names(c)
    /\ said \subseteq Whole

\* What an apply changed is the diff that the caller saw: each resource it names stood as the dry run had read it, until
\* the commit.
AppliedIsSeen == "Unseen" \notin bad
\* An apply that was answered has the whole bundle in the project at its commit, and one that was refused, failed or
\* was killed left nothing.
AllOrNothing == "NotAll" \notin bad /\ \A c \in Whole : at[c] # "done" => part[c] = {}
\* The active deployment is the one whose bundle was applied last, at every moment.
ActiveIsApplied == \A l \in Labels : active[l] = IF applied # 0 /\ LabelOf(applied) = l THEN applied ELSE 0
\* Two labels never have an active bundle at the same time: each covers the whole project.
OneLabel == \A l, m \in Labels : active[l] # 0 /\ active[m] # 0 => l = m
\* A sweep never deletes the active deployment of a label, nor the one its rollback goes to.
RollbackStays == "Swept" \notin bad
\* A promote names the deployment it replaced, which is where a rollback goes to.
ReplacedIsNamed == "Replaced" \notin bad
\* No pipeline runs a job that is not there.
JobsExist == proj.pipe # None => proj.job # None
\* A single update changes the field it was asked to change, and never puts back what it had read before an apply.
UpdateKeepsTheRest == "Overwrote" \notin bad
\* An apply that others can see has its event.
EventWithApply == \A c \in Whole : at[c] = "done" => c \in said
\* Every call is answered: no two calls wait for each other.
EveryCallEnds == <>(\A c \in Calls : at[c] \in Over)
=============================================================================
