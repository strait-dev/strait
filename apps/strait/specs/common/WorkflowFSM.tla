------------------------------ MODULE WorkflowFSM -----------------------------
(***************************************************************************)
(* The workflow run state machine of internal/domain/workflow_fsm.go,      *)
(* once, for every spec that moves a workflow run. A spec EXTENDS          *)
(* WorkflowFSM through a symlink in its directory and asserts that each    *)
(* step of its workflow run state is a legal edge.                         *)
(*                                                                         *)
(* TestSpecsWorkflowFSMsMatchDomain (internal/domain/specs_workflowfsm_    *)
(* test.go) derives the move table from the Go code and fails when         *)
(* WfMoves below differs from it. Keep one pair per line: that test reads  *)
(* this file.                                                              *)
(***************************************************************************)

WfStates == {"pending", "running", "paused", "completed", "failed", "timed_out",
             "canceled", "compensating", "compensated", "compensation_failed"}

\* internal/domain/workflow_fsm.go, validWorkflowTransitions: a state with no
\* entry is final. A failed or timed out run moves to running when an operator retries
\* one of its steps.
WfMoves == {
    <<"pending", "running">>,
    <<"pending", "canceled">>,
    <<"running", "paused">>,
    <<"running", "completed">>,
    <<"running", "failed">>,
    <<"running", "timed_out">>,
    <<"running", "canceled">>,
    <<"paused", "running">>,
    <<"paused", "completed">>,
    <<"paused", "failed">>,
    <<"paused", "timed_out">>,
    <<"paused", "canceled">>,
    <<"failed", "running">>,
    <<"failed", "compensating">>,
    <<"timed_out", "running">>,
    <<"timed_out", "compensating">>,
    <<"compensating", "compensated">>,
    <<"compensating", "compensation_failed">>,
    <<"compensating", "canceled">>
}

FinalWfStates == {s \in WfStates : \A t \in WfStates : <<s, t>> \notin WfMoves}

\* WorkflowRunStatus.IsTerminal: a run in one of these states is over for the
\* engine, though failed and timed_out can still move to compensating.
TerminalWfStates == {"completed", "failed", "timed_out", "canceled",
                     "compensated", "compensation_failed"}

IsWfState(s) == s \in WfStates

\* The step of one workflow run's state: it stays or takes an edge of the table.
WfStep(s, t) == s = t \/ <<s, t>> \in WfMoves

=============================================================================
