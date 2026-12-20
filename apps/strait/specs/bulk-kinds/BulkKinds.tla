----------------------------- MODULE BulkKinds ------------------------------
(* Bulk requests that name runs of several kinds. A request is one           *)
(* transaction: what it locks for one run it keeps until it commits. Two     *)
(* shapes:                                                                   *)
(*                                                                           *)
(* "cancel": a cancel of a pipeline run takes the row of that run and then   *)
(* the job runs of its steps. A cancel of a job run takes the pipeline run   *)
(* whose step it executes and then the job run. Both may start the next step *)
(* and take the project lock of an enqueue then. A cancel of a workflow run  *)
(* takes that run and the runs below it in every project. The end of a child *)
(* takes the counter of the parent that waits for it, and that parent.       *)
(*                                                                           *)
(* "replay": a replay of a pipeline run takes the row of that run, the run   *)
(* limit of its pipeline and the project lock. A replay of a dead letter     *)
(* takes the admission lock when it is limited, the row of the dead letter   *)
(* and the project lock.                                                     *)
(*                                                                           *)
(* Requests for one run take the same locks beside them.                     *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Requests, \* bulk requests
          Singles,  \* requests for one run, and steps that move
          Shape,    \* "cancel" or "replay"
          Order     \* "written", or one of the orders that are not safe

ASSUME Shape \in {"cancel", "replay"}
ASSUME Order \in (IF Shape = "cancel" THEN {"written", "by_kind", "owners_after", "own_project"}
                                      ELSE {"written", "by_kind", "limits_first"})

Pipes == {1, 2}        \* pipeline runs, in the order their rows are taken
Jobs  == {11, 12, 13, 14}  \* unfinished runs of the other kinds, by id
Foreign == {15, 16}    \* runs of another project, below the workflow runs 14 and 13
Dead  == {21, 22}      \* dead letters of the other kinds, by id
Admission == 40        \* the admission lock of the project
Project   == 60        \* the project lock of an enqueue

Owner(j) == CASE j = 11 -> {1} [] j = 12 -> {2} [] OTHER -> {}
Steps(p) == { j \in Jobs : p \in Owner(j) }
Parent(f) == IF f = 15 THEN 14 ELSE 13
Counter(j) == j - 5    \* the counter of a parent that waits, after the pipeline runs
Below(js) == { f \in Foreign : Parent(f) \in js }
(* What the end of the runs fs takes, in one statement: the counters of the  *)
(* parents, then those parents and the runs by id.                           *)
EndOf(fs) == LET parents == { Parent(f) : f \in fs } IN { Counter(j) : j \in parents } \cup parents \cup fs
Owners(js) == UNION { Owner(j) : j \in js }
StepsOf(ps) == UNION { Steps(p) : p \in ps }

(* The run limits of the pipelines, in the order of specs/bulk-replay, which *)
(* is not the order of the runs.                                             *)
Limit(p) == IF p = 1 THEN 52 ELSE 51

Actors == Requests \cup Singles

RECURSIVE Ascending(_)
Ascending(S) == IF S = {} THEN <<>>
                ELSE LET least == CHOOSE x \in S : \A y \in S : x <= y
                     IN <<least>> \o Ascending(S \ {least})

RECURSIVE Flatten(_)
Flatten(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Flatten(Tail(ss))

(* A lock that is already held is taken again without waiting.               *)
RECURSIVE Once(_, _)
Once(s, seen) == IF s = <<>> THEN <<>>
                 ELSE IF Head(s) \in seen THEN Once(Tail(s), seen)
                 ELSE <<Head(s)>> \o Once(Tail(s), seen \cup {Head(s)})

(* ---- cancel ---- *)
CancelPipes(ps) == Ascending(ps) \o Ascending(StepsOf(ps)) \o <<Project>>
CancelJobs(js)  == Ascending(Owners(js)) \o Ascending(js) \o <<Project>>
(* One workflow run after the other: the run, and then the runs below it.    *)
CancelFlow(j) == <<j>> \o Ascending(EndOf(Below({j})))
CancelFlows(js) == (IF 13 \in js THEN CancelFlow(13) ELSE <<>>) \o (IF 14 \in js THEN CancelFlow(14) ELSE <<>>)

BulkCancel(ps, js) ==
  LET items == (IF ps = {} THEN <<>> ELSE CancelPipes(ps)) \o (IF js = {} THEN <<>> ELSE CancelJobs(js \cap {11, 12}) \o CancelFlows(js))
  IN CASE Order = "written" -> Ascending(ps \cup Owners(js))
                                \o Ascending(StepsOf(ps \cup Owners(js)) \cup js \cup EndOf(Below(js))) \o items
       [] Order = "own_project" -> Ascending(ps \cup Owners(js))
                                    \o Ascending(StepsOf(ps \cup Owners(js)) \cup js) \o items
       [] Order = "owners_after" ->
            Ascending(ps) \o Ascending(Owners(js)) \o Ascending(StepsOf(ps) \cup js \cup EndOf(Below(js))) \o items
       [] OTHER -> items

(* The last set is the end, or the bulk cancel, of runs in the other project.*)
SingleCancels ==
  { CancelPipes({p}) : p \in Pipes } \cup { CancelJobs({j}) : j \in {11, 12} }
    \cup { Ascending({j} \cup EndOf(Below({j}))) : j \in {13, 14} }
    \cup { Ascending(EndOf(fs)) : fs \in (SUBSET Foreign) \ {{}} }

(* ---- replay ---- *)
ReplayPipe(p) == <<p, Limit(p), Project>>
ReplayDead(d, limited) == (IF limited THEN <<Admission>> ELSE <<>>) \o <<d, Project>>

BulkReplay(ps, ds, limited) ==
  LET pipes == Ascending(ps)
      dead == Ascending(ds)
      limits == Ascending({ Limit(p) : p \in ps })
      admit == IF limited /\ ds # {} THEN <<Admission>> ELSE <<>>
      pipeItems == Flatten([i \in DOMAIN pipes |-> ReplayPipe(pipes[i])])
      deadItems == Flatten([i \in DOMAIN dead |-> ReplayDead(dead[i], limited)])
  IN CASE Order = "written" -> admit \o pipes \o dead \o limits \o pipeItems \o deadItems
       [] Order = "limits_first" -> admit \o limits \o dead \o pipeItems \o deadItems
       [] OTHER -> pipes \o limits \o pipeItems \o admit \o dead \o deadItems

(* A trigger under a limit, the start of a pipeline, a replay of one run,    *)
(* and a step of a pipeline run that starts a run of another pipeline.       *)
SingleReplays ==
  {<<Admission, Project>>}
    \cup { <<Limit(p), Project>> : p \in Pipes }
    \cup { <<p, Limit(q), Project>> : p, q \in Pipes }
    \cup { ReplayDead(d, limited) : d \in Dead, limited \in BOOLEAN }

VARIABLES program,  \* the locks each actor takes, in order
          next,     \* the lock each actor is at
          held,     \* what each actor holds
          finished  \* actors that committed

vars == <<program, next, held, finished>>

BulkPrograms ==
  IF Shape = "cancel"
  THEN { BulkCancel(ps, js) : ps \in SUBSET Pipes, js \in SUBSET Jobs }
  ELSE { BulkReplay(ps, ds, limited) : ps \in SUBSET Pipes, ds \in SUBSET Dead, limited \in BOOLEAN }

Init ==
  /\ \E bulk \in [Requests -> BulkPrograms],
        single \in [Singles -> IF Shape = "cancel" THEN SingleCancels ELSE SingleReplays] :
       program = [a \in Actors |-> Once(IF a \in Singles THEN single[a] ELSE bulk[a], {})]
  /\ next = [a \in Actors |-> 1]
  /\ held = [a \in Actors |-> {}]
  /\ finished = {}

Pending(a) == a \notin finished /\ next[a] <= Len(program[a])
Want(a) == program[a][next[a]]
Holder(l) == { a \in Actors : l \in held[a] }

(* A row lock or an advisory lock: taken when free, kept when already held.  *)
Take(a) ==
  /\ Pending(a) /\ Holder(Want(a)) \subseteq {a}
  /\ held' = [held EXCEPT ![a] = @ \cup {Want(a)}]
  /\ next' = [next EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<program, finished>>

Commit(a) ==
  /\ a \notin finished /\ next[a] > Len(program[a])
  /\ held' = [held EXCEPT ![a] = {}]
  /\ finished' = finished \cup {a}
  /\ UNCHANGED <<program, next>>

Done == finished = Actors /\ UNCHANGED vars

Next == (\E a \in Actors : Take(a) \/ Commit(a)) \/ Done

Spec == Init /\ [][Next]_vars

Blocked(a) == Pending(a) /\ Holder(Want(a)) \ {a} # {}

RECURSIVE Reaches(_, _, _)
Reaches(from, to, seen) ==
  /\ Blocked(from)
  /\ \E h \in Holder(Want(from)) \ {from} :
       h = to \/ (h \notin seen /\ Reaches(h, to, seen \cup {h}))

TypeOK == finished \subseteq Actors

(* No request waits in a cycle, which Postgres would break by failing one.   *)
NoDeadlock == \A a \in Actors : ~Reaches(a, a, {a})
=============================================================================
