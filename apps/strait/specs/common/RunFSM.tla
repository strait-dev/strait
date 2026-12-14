-------------------------------- MODULE RunFSM --------------------------------
(***************************************************************************)
(* The run state machine of internal/domain/run_state.go, once, for every  *)
(* spec that moves a run. A spec EXTENDS RunFSM through a symlink in its   *)
(* directory and asserts that each step of its run state is a legal edge.  *)
(*                                                                         *)
(* TestSpecsRunFSMMatchesDomain (internal/domain/specs_runfsm_test.go)     *)
(* derives the move table from the Go code and fails when RunMoves below   *)
(* differs from it, and when a spec writes a move table of its own. Keep   *)
(* one pair per line: that test reads this file.                           *)
(*                                                                         *)
(* RunMoves is the table of a job. A code-first run (a workflow or an      *)
(* agent) and a pipeline run have a table of their own further down, from  *)
(* run_kind_state.go, with the undo of a pipeline run from undo_state.go.  *)
(***************************************************************************)

RunStates == {"scheduled", "queued", "running", "waiting", "paused", "completed",
              "failed", "timed_out", "expired", "canceled", "dead_letter"}

\* internal/domain/run_state.go, runMoves: a state with no entry is final.
RunMoves == {
    <<"scheduled", "queued">>,
    <<"scheduled", "canceled">>,
    <<"scheduled", "expired">>,
    <<"queued", "running">>,
    <<"queued", "canceled">>,
    <<"queued", "expired">>,
    <<"queued", "timed_out">>,
    <<"running", "waiting">>,
    <<"running", "paused">>,
    <<"running", "completed">>,
    <<"running", "failed">>,
    <<"running", "timed_out">>,
    <<"running", "canceled">>,
    <<"running", "dead_letter">>,
    <<"running", "queued">>,
    <<"waiting", "running">>,
    <<"waiting", "queued">>,
    <<"waiting", "timed_out">>,
    <<"waiting", "canceled">>,
    <<"paused", "queued">>,
    <<"paused", "canceled">>,
    <<"paused", "timed_out">>
}

FinalRunStates == {s \in RunStates : \A t \in RunStates : <<s, t>> \notin RunMoves}
OpenRunStates == RunStates \ FinalRunStates

\* A run row never holds a state the code does not know.
IsRunState(s) == s \in RunStates

\* The step of one run's state: it stays or takes an edge of the table.
RunStep(s, t) == s = t \/ <<s, t>> \in RunMoves

\* internal/domain/run_kind_state.go, codeFirstOnlyMoves: what a code-first run adds to RunMoves.
CodeFirstOnlyMoves == {
    <<"queued", "paused">>,
    <<"waiting", "paused">>,
    <<"paused", "waiting">>
}

CodeFirstMoves == RunMoves \cup CodeFirstOnlyMoves

CodeFirstStep(s, t) == s = t \/ <<s, t>> \in CodeFirstMoves

\* internal/domain/run_kind_state.go, pipelineRunMoves and pipelineRunStates: a pipeline run is never
\* claimed, so it never takes the other states (the check runs_pipeline_state_check).
PipelineStates == {"running", "paused", "completed", "failed", "timed_out", "canceled"}

PipelineMoves == {
    <<"running", "paused">>,
    <<"running", "completed">>,
    <<"running", "failed">>,
    <<"running", "timed_out">>,
    <<"running", "canceled">>,
    <<"paused", "running">>,
    <<"paused", "completed">>,
    <<"paused", "failed">>,
    <<"paused", "timed_out">>,
    <<"paused", "canceled">>
}

FinalPipelineStates == {s \in PipelineStates : \A t \in PipelineStates : <<s, t>> \notin PipelineMoves}

PipelineStep(s, t) == s = t \/ <<s, t>> \in PipelineMoves

\* internal/domain/undo_state.go: the undo beside the final state of a pipeline run. "none" stands
\* for a NULL undo_state.
UndoStates == {"none", "running", "done", "failed"}

UndoMoves == {
    <<"none", "running">>,
    <<"none", "failed">>,
    <<"running", "done">>,
    <<"running", "failed">>
}

UndoStep(s, t) == s = t \/ <<s, t>> \in UndoMoves

\* CheckRunUndo and the check runs_undo_run_check: the ends that can have an undo.
UndoneStates == {"failed", "timed_out", "canceled"}

(***************************************************************************)
(* A spec that names its states differently ("done", "dead", "final") says *)
(* which run states each of its names stands for. A step then has to be    *)
(* some legal edge between two of them. The narrower the sets, the closer  *)
(* the check: name only the states the spec's code path can reach.         *)
(***************************************************************************)
LiftedStep(A, B) == A = B \/ \E a \in A, b \in B : <<a, b>> \in RunMoves

=============================================================================
