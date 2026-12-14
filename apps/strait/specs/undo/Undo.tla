-------------------------------- MODULE Undo --------------------------------
\* The undo steps of a pipeline run: a run ends while some of its steps are done and some still run, and
\* a linked undo run takes the work back in reverse order. Cancels, kills, a step whose answer is lost,
\* an undo step that fails, and a retry of the pipeline. Design model of P5, written before the code.
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  MaxFaults,
  \* The rules. Each Broken configuration turns one off.
  OneCommit,     \* the undo run is created in the transaction that ends the run
  AfterSteps,    \* it starts when no step of the run is under way
  UndoUnknown,   \* a step that started and never answered is undone too
  Reverse,       \* a step is undone after the steps that depend on it
  SaveEach,      \* an undo step that ended is saved, so a replay does not run it again
  GoOn,          \* an undo step that fails for good does not stop the others
  IgnoreCancel,  \* a cancel of the pipeline or of the undo run leaves the undo alone
  RetryWaits     \* a retry of the pipeline starts after the undo has ended

Steps == 1..3
Needs(s) == IF s = 1 THEN {} ELSE {1}      \* 2 and 3 depend on 1
After(s) == {t \in Steps : s \in Needs(t)}

VARIABLES
  run,        \* the pipeline run
  step,       \* step -> "none", "running", "completed", "lost" (it started and its answer never came)
  world,      \* step -> whose work is in the world: "none", "old" run, "new" run
  undo,       \* the undo run: "none", "todo" (after the commit), "scheduled", "queued", "running", final
  back,       \* step -> "none", "running", "completed", "failed": its undo step
  mem,        \* undo steps that ended and are not saved; only without SaveEach
  new,        \* the retry: "none", "asked", "running"
  faults, bad

vars == <<run, step, world, undo, back, mem, new, faults, bad>>
Final == {"completed", "failed", "canceled"}

Init ==
  /\ run = "running" /\ step = [s \in Steps |-> "none"] /\ world = [s \in Steps |-> "none"]
  /\ undo = "none" /\ back = [s \in Steps |-> "none"] /\ mem = {} /\ new = "none" /\ faults = 0 /\ bad = {}

Start(s) ==
  /\ run = "running" /\ step[s] = "none" /\ \A t \in Needs(s) : step[t] = "completed"
  /\ step' = [step EXCEPT ![s] = "running"]
  /\ UNCHANGED <<run, world, undo, back, mem, new, faults, bad>>
\* The job of the step does its work in the world, before it answers. A cancel may reach it too late.
Act(s) ==
  /\ step[s] = "running" /\ world[s] = "none" /\ world' = [world EXCEPT ![s] = "old"]
  /\ UNCHANGED <<run, step, undo, back, mem, new, faults, bad>>
\* The answer of the job. After the end of the run it is saved on the step and moves nothing else.
Reply(s) ==
  /\ step[s] = "running" /\ world[s] = "old" /\ step' = [step EXCEPT ![s] = "completed"]
  /\ UNCHANGED <<run, world, undo, back, mem, new, faults, bad>>
\* After the end of the run, the lease of a step runs out with no answer.
Lost(s) ==
  /\ step[s] = "running" /\ run \in Final /\ step' = [step EXCEPT ![s] = "lost"]
  /\ UNCHANGED <<run, world, undo, back, mem, new, faults, bad>>

\* The run fails, times out or is canceled.
End(s) ==
  /\ run = "running" /\ run' = s /\ undo' = IF OneCommit THEN "scheduled" ELSE "todo"
  /\ UNCHANGED <<step, world, back, mem, new, faults, bad>>
Complete == run = "running" /\ (\A s \in Steps : step[s] = "completed") /\ run' = "completed"
  /\ UNCHANGED <<step, world, undo, back, mem, new, faults, bad>>
CreateLater == undo = "todo" /\ undo' = "scheduled" /\ UNCHANGED <<run, step, world, back, mem, new, faults, bad>>
CreateLost == undo = "todo" /\ faults < MaxFaults /\ faults' = faults + 1 /\ undo' = "none"
  /\ UNCHANGED <<run, step, world, back, mem, new, bad>>

Release ==
  /\ undo = "scheduled" /\ (AfterSteps => \A s \in Steps : step[s] # "running") /\ undo' = "queued"
  /\ UNCHANGED <<run, step, world, back, mem, new, faults, bad>>
Claim == undo = "queued" /\ undo' = "running" /\ UNCHANGED <<run, step, world, back, mem, new, faults, bad>>

\* The steps to undo, read when the undo run starts.
ToUndo == {s \in Steps : step[s] = "completed" \/ (UndoUnknown /\ step[s] = "lost")}
Ended(s) == back[s] \in {"completed", "failed"} \/ s \in mem
Begin(s) ==
  /\ undo = "running" /\ s \in ToUndo /\ back[s] = "none" /\ s \notin mem
  /\ Reverse => \A t \in After(s) \cap ToUndo : Ended(t)
  /\ back' = [back EXCEPT ![s] = "running"]
  /\ bad' = bad \cup (IF \E t \in After(s) \cap ToUndo : ~Ended(t) THEN {"Order"} ELSE {})
                \cup (IF world[s] # "old" /\ step[s] = "completed" THEN {"Twice"} ELSE {})
  /\ UNCHANGED <<run, step, world, undo, mem, new, faults>>
\* The undo job takes back what it finds, whoever made it, and answers.
Undone(s) ==
  /\ undo = "running" /\ back[s] = "running"
  /\ world' = [world EXCEPT ![s] = "none"]
  /\ bad' = IF world[s] = "new" THEN bad \cup {"NewWork"} ELSE bad
  /\ IF SaveEach THEN back' = [back EXCEPT ![s] = "completed"] /\ UNCHANGED mem
                 ELSE back' = [back EXCEPT ![s] = "none"] /\ mem' = mem \cup {s}
  /\ UNCHANGED <<run, step, undo, new, faults>>
\* Its tries are used up.
Fails(s) ==
  /\ undo = "running" /\ back[s] = "running" /\ faults < MaxFaults /\ faults' = faults + 1
  /\ back' = [back EXCEPT ![s] = "failed"] /\ undo' = IF GoOn THEN undo ELSE "failed"
  /\ UNCHANGED <<run, step, world, mem, new, bad>>
Crash ==
  /\ undo = "running" /\ faults < MaxFaults /\ faults' = faults + 1 /\ undo' = "queued" /\ mem' = {}
  /\ back' = [s \in Steps |-> IF back[s] = "running" THEN "none" ELSE back[s]]
  /\ UNCHANGED <<run, step, world, new, bad>>
Finish ==
  /\ undo = "running" /\ \A s \in ToUndo : Ended(s)
  /\ undo' = IF \E s \in Steps : back[s] = "failed" THEN "failed" ELSE "completed"
  /\ UNCHANGED <<run, step, world, back, mem, new, faults, bad>>
\* Somebody cancels while the undo is on its way.
CancelUndo == ~IgnoreCancel /\ undo \in {"scheduled", "queued", "running"} /\ undo' = "canceled"
  /\ UNCHANGED <<run, step, world, back, mem, new, faults, bad>>

\* A person retries the pipeline: a new linked run, which does the same work again.
Retry ==
  /\ run \in {"failed", "canceled"} /\ new = "none" /\ new' = "asked"
  /\ UNCHANGED <<run, step, world, undo, back, mem, faults, bad>>
NewStarts ==
  /\ new = "asked" /\ (RetryWaits => undo \in Final) /\ new' = "running"
  /\ UNCHANGED <<run, step, world, undo, back, mem, faults, bad>>
NewActs(s) ==
  /\ new = "running" /\ world[s] # "new" /\ world' = [world EXCEPT ![s] = "new"]
  /\ UNCHANGED <<run, step, undo, back, mem, new, faults, bad>>

Next ==
  \/ \E s \in Steps : Start(s) \/ Act(s) \/ Reply(s) \/ Lost(s) \/ Begin(s) \/ Undone(s) \/ Fails(s) \/ NewActs(s)
  \/ End("failed") \/ End("canceled") \/ Complete \/ CreateLater \/ CreateLost \/ Release \/ Claim \/ Crash \/ Finish
  \/ CancelUndo \/ Retry \/ NewStarts
Spec ==
  /\ Init /\ [][Next]_vars /\ WF_vars(CreateLater) /\ WF_vars(Release) /\ WF_vars(Claim) /\ WF_vars(Finish) /\ WF_vars(NewStarts)
  /\ \A s \in Steps : WF_vars(Lost(s)) /\ WF_vars(Begin(s)) /\ WF_vars(Undone(s))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"running"} \cup Final /\ undo \in {"none", "todo", "scheduled", "queued", "running"} \cup Final
  /\ step \in [Steps -> {"none", "running", "completed", "lost"}] /\ back \in [Steps -> {"none", "running", "completed", "failed"}]
\* When the undo run completes, none of the old run's work is left in the world.
NothingLeft == undo = "completed" => \A s \in Steps : world[s] # "old"
\* Also with a step that failed for good, every other one was undone.
EachHasItsTurn == undo \in Final => \A s \in ToUndo : Ended(s)
\* A step is undone after the steps that depend on it.
ReverseOrder == "Order" \notin bad
\* An undo step that ended is never run again.
EachOnce == "Twice" \notin bad
\* A cancel during the undo does not lose it.
CancelKeepsUndo == undo # "canceled"
\* The undo of the old run never takes back the work of its retry.
RetryKeepsItsWork == "NewWork" \notin bad
RunMovesLegal == [][PipelineStep(run, run') /\ (undo \in {"none", "todo"} \/ RunStep(undo, undo'))]_vars
\* runs.undo_state of the pipeline run, as its undo run goes on. It stays running while the undo run
\* waits for the last steps.
UndoColumn(u) ==
  CASE u \in {"none", "todo"} -> "none"
    [] u = "completed" -> "done"
    [] u \in {"failed", "canceled"} -> "failed"
    [] OTHER -> "running"
UndoMovesLegal == [][UndoStep(UndoColumn(undo), UndoColumn(undo')) /\ (UndoColumn(undo') # "none" => run' \in UndoneStates)]_vars
\* Every run that failed or was canceled has its undo, to the end.
UndoEnds == (run \in {"failed", "canceled"}) ~> (undo \in Final)
=============================================================================
