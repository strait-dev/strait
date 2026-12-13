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

(***************************************************************************)
(* A spec that names its states differently ("done", "dead", "final") says *)
(* which run states each of its names stands for. A step then has to be    *)
(* some legal edge between two of them. The narrower the sets, the closer  *)
(* the check: name only the states the spec's code path can reach.         *)
(***************************************************************************)
LiftedStep(A, B) == A = B \/ \E a \in A, b \in B : <<a, b>> \in RunMoves

=============================================================================
