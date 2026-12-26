-------------------------------- MODULE WaitFSM --------------------------------
(***************************************************************************)
(* The state machine of one row of run_waits (a wait of a run for an      *)
(* event, a child run or a time), once, for every spec that moves a wait. *)
(*                                                                         *)
(* The code holds no Go table of these moves. TestSpecsWaitApprovalFSMs- *)
(* MatchCode derives the table from the code instead: the states from     *)
(* domain.EventTriggerStatuses and the CHECK run_waits_status_check, the  *)
(* moves from every UPDATE of run_waits.status in internal/store and in   *)
(* the migrations, each of which must be guarded by status = 'waiting'.   *)
(* Keep one pair per line: that test reads this file.                      *)
(***************************************************************************)

WaitStates == {"waiting", "received", "timed_out", "canceled"}

\* Every statement that ends a wait updates a row WHERE status = 'waiting'.
WaitMoves == {
    <<"waiting", "received">>,
    <<"waiting", "timed_out">>,
    <<"waiting", "canceled">>
}

FinalWaitStates == {s \in WaitStates : \A t \in WaitStates : <<s, t>> \notin WaitMoves}

\* The step of one wait's status: it stays or takes an edge of the table.
WaitStep(s, t) == s = t \/ <<s, t>> \in WaitMoves

=============================================================================
