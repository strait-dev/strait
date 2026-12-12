------------------------------ MODULE StepRunFSM ------------------------------
(***************************************************************************)
(* The step run state machine of internal/domain/workflow_fsm.go           *)
(* (validStepTransitions, the status of a workflow_step_runs row), once,   *)
(* for every spec that moves a step run.                                   *)
(*                                                                         *)
(* TestSpecsWorkflowFSMsMatchDomain derives the move table from the Go     *)
(* code and fails when SRMoves below differs from it. Keep one pair per    *)
(* line: that test reads this file.                                        *)
(*                                                                         *)
(* The code does not enforce this table: store.UpdateStepRunStatus checks  *)
(* only that a final step is not left, and nothing calls                   *)
(* domain.ValidateStepTransition. A model that moves a step run says which *)
(* moves of the code are outside the table (see specs/workflowrun).        *)
(***************************************************************************)

SRStates == {"pending", "waiting", "running", "completed", "failed", "skipped", "canceled"}

\* internal/domain/workflow_fsm.go, validStepTransitions: a state with no
\* entry is final.
SRMoves == {
    <<"pending", "waiting">>,
    <<"pending", "running">>,
    <<"pending", "skipped">>,
    <<"pending", "canceled">>,
    <<"pending", "completed">>,
    <<"waiting", "running">>,
    <<"waiting", "skipped">>,
    <<"waiting", "canceled">>,
    <<"waiting", "completed">>,
    <<"waiting", "failed">>,
    <<"running", "completed">>,
    <<"running", "failed">>,
    <<"running", "canceled">>
}

\* internal/domain/workflow_fsm.go, validStepReopens: the retry and replay routes take a step
\* that ended back to pending. These are not moves of the table above, so an ended step stays
\* final for every write of the engine.
SRReopens == {
    <<"completed", "pending">>,
    <<"failed", "pending">>,
    <<"skipped", "pending">>,
    <<"canceled", "pending">>
}

FinalSRStates == {s \in SRStates : \A t \in SRStates : <<s, t>> \notin SRMoves}
OpenSRStates == SRStates \ FinalSRStates

IsSRState(s) == s \in SRStates

\* The step of one step run's state: it stays or takes an edge of the table.
SRStep(s, t) == s = t \/ <<s, t>> \in SRMoves

\* The step of one step run's state that is an operator reopening it.
SRReopen(s, t) == <<s, t>> \in SRReopens

=============================================================================
