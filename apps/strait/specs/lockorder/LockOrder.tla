---------------------------- MODULE LockOrder ----------------------------
(* The row locks of the writers that can hold several runs at once. Each      *)
(* actor takes the rows of its plan one at a time and keeps them until its    *)
(* statement ends. A cycle of waits is a deadlock Postgres has to break.      *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  \* The writers of a configuration: those of job runs, or those of pipeline runs beside the set
  \* moves and the end of a child.
  Actors,
  \* A set move locks the open attempts itself, in run order, before it writes.
  SetOrdersAttempts,
  \* The silence fence takes a run before its attempt, like every other move.
  SilenceLocksRunFirst,
  \* The heartbeat batch takes attempts in run order.
  BeatOrdered,
  \* A heartbeat of one run takes no explicit lock, so it holds the one attempt its update writes
  \* and nothing else. Without the guard the same plain update would be used for two runs.
  LoneBeatHoldsOne,
  \* A statement that ends a child a parent awaits locks the parent's counter before the child it
  \* moves; a set move that holds both also takes the parent and its runs together by run id.
  \* Without the guard the end locks the child, and takes the counter and the parent in the function
  \* it calls.
  EndLocksParentFirst,
  \* The end of a step takes the row of its pipeline run before any row of a job run.
  PipelineRowsFirst,
  \* A statement that takes several pipeline rows takes a child before its parent, not by id.
  ChildPipelineFirst,
  \* The end of a nested pipeline run takes the run above it before it moves job runs.
  NestedLocksParentFirst,
  \* The end of a tree of pipeline runs moves the job runs of all of them in one set, by id.
  TreeMovesOnce,
  \* An event takes the pipeline run of a wait before the wait.
  EventLocksRunFirst,
  \* The end of a pipeline run leaves its timeout timer, which the timer driver takes before the run.
  EndLeavesTimer,
  \* The timer batch that starts the child of a workflow invoke takes the project's admission lock before it
  \* locks the parent, as every trigger does.
  ChildStartAdmitsFirst,
  \* The cancel of a run with the runs below it locks all of them before it moves the first.
  CancelLocksTreeFirst

\* Run1 is a parent that waits for its child Run2, and Cnt is the counter row of Run1. The parent
\* is older than its child, so a statement that moves both takes the parent first.
Run1 == "run1"  Run2 == "run2"
Att1 == "att1"  Att2 == "att2"
Cnt == "cnt"
\* Pipe1 is a pipeline run and Pipe2 the nested run one of its steps started, so Pipe1 has the lower
\* id. Run1 is also the job run of a step of Pipe1, and Run2 of one of Pipe2.
Pipe1 == "pipe1"  Pipe2 == "pipe2"
Step1 == "step1"  Step2 == "step2"
Wait1 == "wait1"
Timer1 == "timer1"
\* Adm is the admission advisory lock of the project of Run1 (store.ProjectAdmissionLockKey).
Adm == "adm"
Locks == {Run1, Run2, Att1, Att2, Cnt, Pipe1, Pipe2, Step1, Step2, Wait1, Timer1, Adm}

Runs == <<Run1, Run2>>
InOrder == <<Att1, Att2>>
Reversed == <<Att2, Att1>>

\* The rows of both pipeline runs, the job runs of both, and what hangs on them.
PipeRows == IF ChildPipelineFirst THEN <<Pipe2, Pipe1>> ELSE <<Pipe1, Pipe2>>
EndOfTree ==
  IF TreeMovesOnce THEN {PipeRows \o <<Cnt>> \o Runs \o InOrder \o <<Wait1, Step2, Step1>>}
  ELSE {PipeRows \o <<Run1, Att1, Wait1, Step1, Cnt, Run2, Att2, Step2>>,
        PipeRows \o <<Cnt, Run2, Att2, Step2, Run1, Att1, Wait1, Step1>>}

\* The orders in which an actor may come to take its locks.
Plans(a) ==
  CASE a = "set" ->
         \* moveRunsSQL: bulk cancel and the completion batch of MoveRuns. Over a parent and the
         \* child it awaits, it takes the counter of the parent first.
         LET base == IF SetOrdersAttempts THEN {Runs \o InOrder}
                     ELSE {Runs \o InOrder, Runs \o Reversed}
         IN IF EndLocksParentFirst THEN {<<Cnt>> \o p : p \in base} ELSE base
    [] a = "silent" ->
         \* The reaper's batch of MoveRuns, fenced on the heartbeat it saw. Over a parent and the
         \* child it awaits, it takes the counter of the parent first, like the set move.
         LET base == IF SilenceLocksRunFirst THEN {Runs \o InOrder} ELSE {InOrder \o Runs}
         IN IF EndLocksParentFirst /\ SilenceLocksRunFirst THEN {<<Cnt>> \o p : p \in base} ELSE base
    [] a = "beat" ->
         \* BatchUpdateHeartbeat writes attempts and no run.
         IF BeatOrdered THEN {InOrder} ELSE {InOrder, Reversed}
    [] a = "lone" ->
         \* beatRuns of one run: a plain update of its open attempt.
         IF LoneBeatHoldsOne THEN {<<Att1>>, <<Att2>>} ELSE {InOrder, Reversed}
    [] a = "single" ->
         \* One move of one run that no parent awaits.
         {<<Run2, Att2>>}
    [] a = "ends" ->
         \* The statement that ends Run2 for its awaiting parent Run1 (runChildEndEffect).
         IF EndLocksParentFirst THEN {<<Cnt, Run2, Run1, Att2>>}
         ELSE {<<Run2, Cnt, Run1, Att2>>}
    [] a = "spawn" ->
         \* CountChildRunsForUpdate: the counter, then the parent the child is counted for.
         {<<Cnt, Run1>>}
    [] a = "trigger" ->
         \* A trigger of a child of Run1 (api.insertChildRun under runs.Admission.Guard): the project's admission
         \* lock, then CountChildRunsForUpdate, the counter and the parent.
         {<<Adm, Cnt, Run1>>}
    [] a = "childstart" ->
         \* The timer batch that starts the child of an invoke of Run1 (workflows.fireWaitTimers): with the guard,
         \* store.LockChildAdmission first, then LockWorkflowRuns and StartWorkflowChild on the parent.
         IF ChildStartAdmitsFirst THEN {<<Adm, Run1>>} ELSE {<<Run1, Adm>>}
    [] a = "cancel" ->
         \* The cancel of Run1 and then of Run2 below it, in one transaction: with the guard
         \* store.LockRunTreesScoped comes first, without it the two moves take their locks in turn.
         IF CancelLocksTreeFirst THEN {<<Cnt>> \o Runs \o InOrder} ELSE {<<Run1, Att1, Cnt, Run2, Att2>>}
    [] a = "step" ->
         \* The end of a job run and of its step in Pipe1, in one transaction.
         IF PipelineRowsFirst THEN {<<Pipe1, Run1, Att1, Step1>>} ELSE {<<Run1, Att1, Step1, Pipe1>>}
    [] a = "nested" ->
         \* A step fails Pipe2: its open job runs are canceled, and the step of Pipe1 hears of it.
         IF NestedLocksParentFirst THEN {<<Pipe2, Pipe1, Cnt, Run2, Att2, Step2, Step1>>}
         ELSE {<<Pipe2, Cnt, Run2, Att2, Step2, Pipe1, Step1>>}
    [] a = "tree" ->
         \* A cancel of Pipe1 with the run below it. A bulk cancel of job runs takes the same rows.
         IF EndLeavesTimer THEN EndOfTree ELSE {p \o <<Timer1>> : p \in EndOfTree}
    [] a = "driver" ->
         \* The timer driver takes the due timer of Pipe1, then ends the tree.
         {<<Timer1>> \o p : p \in EndOfTree}
    [] a = "delete" ->
         \* Retention or the delete of a project, which takes finished runs and their steps.
         {PipeRows \o <<Step2, Step1>>}
    [] a = "event" ->
         \* An event resolves the wait of a step of Pipe1.
         IF EventLocksRunFirst THEN {<<Pipe1, Wait1, Step1>>} ELSE {<<Wait1, Pipe1, Step1>>}

VARIABLES plan, taken, done
vars == <<plan, taken, done>>

\* The actors with more than one order. Only these multiply the initial states.
Choosers == {a \in Actors : Cardinality(Plans(a)) > 1}

Init ==
  /\ \E pick \in [Choosers -> UNION {Plans(a) : a \in Choosers}] :
       /\ \A a \in Choosers : pick[a] \in Plans(a)
       /\ plan = [a \in Actors |-> IF a \in Choosers THEN pick[a] ELSE CHOOSE p \in Plans(a) : TRUE]
  /\ taken = [a \in Actors |-> 0]
  /\ done = [a \in Actors |-> FALSE]

Held(a) == IF done[a] THEN {} ELSE {plan[a][i] : i \in 1..taken[a]}
Free(lock, a) == \A other \in Actors \ {a} : lock \notin Held(other)

Take(a) ==
  /\ ~done[a]
  /\ taken[a] < Len(plan[a])
  /\ Free(plan[a][taken[a] + 1], a)
  /\ taken' = [taken EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<plan, done>>

Commit(a) ==
  /\ ~done[a]
  /\ taken[a] = Len(plan[a])
  /\ done' = [done EXCEPT ![a] = TRUE]
  /\ UNCHANGED <<plan, taken>>

Finished == (\A a \in Actors : done[a]) /\ UNCHANGED vars

Next == Finished \/ \E a \in Actors : Take(a) \/ Commit(a)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ taken \in [Actors -> 0..Cardinality(Locks)]
  /\ done \in [Actors -> BOOLEAN]

\* Two writers never hold the same row.
Exclusive == \A a, b \in Actors : a # b => Held(a) \cap Held(b) = {}
=============================================================================
