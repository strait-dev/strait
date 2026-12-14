------------------------------ MODULE PipelineFSM -----------------------------
(***************************************************************************)
(* The pipeline run state machine of internal/domain/pipeline_fsm.go,      *)
(* once, for every spec that moves a pipeline run. A spec EXTENDS          *)
(* PipelineFSM through a symlink in its directory and asserts that each    *)
(* step of its pipeline run state is a legal edge.                         *)
(*                                                                         *)
(* TestSpecsPipelineFSMsMatchDomain (internal/domain/specs_pipelinefsm_    *)
(* test.go) derives the move table from the Go code and fails when         *)
(* WfMoves below differs from it. Keep one pair per line: that test reads  *)
(* this file.                                                              *)
(***************************************************************************)

WfStates == {"running", "paused", "completed", "failed", "timed_out", "canceled"}

\* internal/domain/pipeline_fsm.go, validPipelineTransitions: a state with no
\* entry is final. A run that ended never moves: a retry is a new run linked to it,
\* and its undo has a state of its own (specs/undo).
WfMoves == {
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

FinalWfStates == {s \in WfStates : \A t \in WfStates : <<s, t>> \notin WfMoves}

\* PipelineRunStatus.IsTerminal: the states a run never leaves.
TerminalWfStates == {"completed", "failed", "timed_out", "canceled"}

IsWfState(s) == s \in WfStates

\* The step of one pipeline run's state: it stays or takes an edge of the table.
WfStep(s, t) == s = t \/ <<s, t>> \in WfMoves

=============================================================================
