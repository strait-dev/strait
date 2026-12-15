-------------------------------- MODULE StepFSM -------------------------------
(***************************************************************************)
(* The step state machine of internal/domain/step_state.go (stepMoves,     *)
(* the state of a step's journal row), once, for every spec that moves a   *)
(* journal step. A step that never ran has no row and no state.            *)
(*                                                                         *)
(* TestSpecsPipelineFSMsMatchDomain derives the move table from the Go     *)
(* code and fails when StepMoves below differs from it. Keep one pair per  *)
(* line: that test reads this file. domain.TransitionStep has no caller    *)
(* outside tests today.                                                    *)
(***************************************************************************)

StepStates == {"running", "waiting", "completed", "failed"}

\* internal/domain/step_state.go, stepMoves: a state with no entry is final. As design.md section 2: the
\* next try of a running step ends it completed or failed, or leaves it running; a wait ends completed or
\* failed. A running step never waits and a wait never runs.
StepMoves == {
    <<"running", "completed">>,
    <<"running", "failed">>,
    <<"waiting", "completed">>,
    <<"waiting", "failed">>
}

FinalStepStates == {s \in StepStates : \A t \in StepStates : <<s, t>> \notin StepMoves}

IsStepState(s) == s \in StepStates

\* The step of one journal step's state: it stays or takes an edge of the table.
JournalStep(s, t) == s = t \/ <<s, t>> \in StepMoves

=============================================================================
