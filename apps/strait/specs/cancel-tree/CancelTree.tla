----------------------------- MODULE CancelTree -----------------------------
(* The cancel of runs with the runs below them, single or bulk. One request   *)
(* names two runs, "p" and "q". Below "p" is "c", below that "g"; "f" is a     *)
(* child of "p" in another project; below "q" is "k". With PipelineRoot "p" is *)
(* a pipeline run and "c" the job run of its step. Runs spawn and finish       *)
(* while the cancel works, and the process that cancels may stop at any step.  *)
(*                                                                             *)
(* A statement reads the runs it will move (Read), then locks them one by one  *)
(* and moves those still unfinished (Take). A run that is spawned between the  *)
(* two is not among them.                                                      *)
EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
  MaxRequests,      \* cancel requests that may be sent
  OneTransaction,   \* the named runs and the runs below them end in one transaction
  EveryLevel,       \* the walk goes below the direct children
  PastFinished,     \* the walk goes on below a run that has finished
  OnlyCanceled,     \* it starts at the runs this request canceled, not at all it named
  UntilNoneLeft,    \* the walk runs again until it finds no unfinished run
  OwnProject,       \* it leaves out the runs of another project
  PipelineRoot,     \* "p" is a pipeline run: its end cancels the job runs of its steps with it
  BelowSteps        \* the end of a pipeline run walks on below those job runs

VARIABLES
  st,        \* the committed state of each run, "none" before it exists
  pc,        \* the cancel: "idle", "read", "take" or "commit"
  held,      \* the runs its transaction has locked
  moved,     \* the runs its transaction has canceled and not committed
  roots,     \* the named runs this request canceled
  seen,      \* the runs the walk read
  asked,     \* requests sent
  ended      \* runs a committed cancel of their own ended

vars == <<st, pc, held, moved, roots, seen, asked, ended>>

Runs == {"p", "c", "g", "f", "q", "k"}
Named == {"p", "q"}
Parent == [r \in Runs |-> CASE r = "c" -> "p" [] r = "g" -> "c" [] r = "f" -> "p" [] r = "k" -> "q" [] OTHER -> "none"]
Foreign == {"f"}

\* The runs above r, r left out.
RECURSIVE Above(_)
Above(r) == IF Parent[r] = "none" THEN {} ELSE {Parent[r]} \cup Above(Parent[r])

Init ==
  /\ st = [r \in Runs |-> IF r = "g" THEN "none" ELSE "running"]
  /\ pc = "idle"
  /\ held = {} /\ moved = {} /\ roots = {} /\ seen = {}
  /\ asked = 0
  /\ ended = {}

(* api.insertChildRun: the spawn holds the parent's claim until it commits, so *)
(* a canceled or finished parent spawns nothing.                               *)
Spawn(r) ==
  /\ st[r] = "none"
  /\ st[Parent[r]] = "running"
  /\ Parent[r] \notin held
  /\ st' = [st EXCEPT ![r] = "running"]
  /\ UNCHANGED <<pc, held, moved, roots, seen, asked, ended>>

Finish(r) ==
  /\ st[r] = "running"
  /\ r \notin held
  /\ st' = [st EXCEPT ![r] = "completed"]
  /\ UNCHANGED <<pc, held, moved, roots, seen, asked, ended>>

\* With OneTransaction a move waits for the commit; without, each statement commits.
Cancel(runs) ==
  IF OneTransaction
  THEN /\ held' = held \cup runs
       /\ moved' = moved \cup runs
       /\ UNCHANGED st
  ELSE /\ st' = [r \in Runs |-> IF r \in runs THEN "canceled" ELSE st[r]]
       /\ UNCHANGED <<held, moved>>

\* The unfinished job runs of the steps of a pipeline run among runs.
StepRuns(runs) == IF PipelineRoot /\ "p" \in runs THEN {r \in {"c"} : st[r] = "running"} ELSE {}

(* The named runs that have not finished are canceled. A pipeline run that     *)
(* fails or times out ends the same way.                                       *)
CancelNamed ==
  /\ pc = "idle"
  /\ asked < MaxRequests
  /\ asked' = asked + 1
  /\ roots' = {r \in Named : st[r] = "running"}
  /\ Cancel(roots' \cup StepRuns(roots'))
  /\ ended' = IF OneTransaction THEN ended ELSE ended \cup roots'
  /\ pc' = "read"
  /\ UNCHANGED seen

From == IF OnlyCanceled THEN roots ELSE Named

\* The walk reaches r from one of the runs it starts at.
Reached(r) ==
  /\ Above(r) \cap From # {}
  /\ EveryLevel \/ Parent[r] \in From
  /\ PastFinished \/ \A a \in Above(r) \ From : st[a] # "completed"
  /\ OwnProject => r \notin Foreign
  /\ (PipelineRoot /\ ~BelowSteps) => "p" \notin Above(r)

Left == {r \in Runs : st[r] = "running" /\ r \notin moved /\ Reached(r)}

Read ==
  /\ pc = "read"
  /\ seen' = Left
  /\ pc' = IF Left = {} THEN "commit" ELSE "take"
  /\ UNCHANGED <<st, held, moved, roots, asked, ended>>

Take ==
  /\ pc = "take"
  /\ Cancel({r \in seen : st[r] = "running"})
  /\ pc' = IF UntilNoneLeft THEN "read" ELSE "commit"
  /\ UNCHANGED <<roots, seen, asked, ended>>

Commit ==
  /\ pc = "commit"
  /\ st' = [r \in Runs |-> IF r \in moved THEN "canceled" ELSE st[r]]
  /\ ended' = ended \cup roots
  /\ pc' = "idle"
  /\ held' = {} /\ moved' = {} /\ roots' = {} /\ seen' = {}
  /\ UNCHANGED asked

(* The process dies or the caller goes away: what did not commit is undone.    *)
Stop ==
  /\ pc # "idle"
  /\ pc' = "idle"
  /\ held' = {} /\ moved' = {} /\ roots' = {} /\ seen' = {}
  /\ UNCHANGED <<st, asked, ended>>

Next ==
  \/ \E r \in {"g"} : Spawn(r)
  \/ \E r \in Runs : Finish(r)
  \/ CancelNamed \/ Read \/ Take \/ Commit \/ Stop

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ st \in [Runs -> {"none", "running", "completed", "canceled"}]
  /\ pc \in {"idle", "read", "take", "commit"}
  /\ held \subseteq Runs /\ moved \subseteq Runs /\ roots \subseteq Named /\ seen \subseteq Runs
  /\ asked \in 0..MaxRequests
  /\ ended \subseteq Named

\* Once a cancel is over, however it ended, no run of the project is left unfinished below a run it canceled.
NothingLeftBelow ==
  pc = "idle" => \A r \in Runs \ Foreign : st[r] = "running" => Above(r) \cap ended = {}

\* A run ends canceled only by its own cancel or by that of a run above it.
OthersUntouched ==
  \A r \in Runs : st[r] = "canceled" => ({r} \cup Above(r)) \cap (ended \cup roots) # {}

OtherProjectsUntouched == \A r \in Foreign : st[r] # "canceled"

RunMovesLegal ==
  [][\A r \in Runs : IF st[r] = "none" THEN st'[r] \in {"none", "running"} ELSE RunStep(st[r], st'[r])]_vars
=============================================================================
