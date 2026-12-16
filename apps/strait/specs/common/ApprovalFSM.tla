------------------------------ MODULE ApprovalFSM ------------------------------
(***************************************************************************)
(* The state machine of one row of approvals, once, for every spec that   *)
(* moves an approval.                                                      *)
(*                                                                         *)
(* The code holds no Go table of these moves. TestSpecsWaitApprovalFSMs- *)
(* MatchCode derives the table from the code instead: the states from the *)
(* State constants of internal/approvals and the CHECK                    *)
(* approvals_state_check, the moves from every UPDATE of approvals.state  *)
(* in internal/store, each of which must be guarded by state = 'pending'. *)
(* Keep one pair per line: that test reads this file.                      *)
(***************************************************************************)

ApprovalStates == {"pending", "approved", "rejected", "expired", "canceled"}

\* DecideApproval, EndApprovals, CancelApprovalsOfRuns and CancelApprovalOfStep
\* each update a row WHERE state = 'pending'.
ApprovalMoves == {
    <<"pending", "approved">>,
    <<"pending", "rejected">>,
    <<"pending", "expired">>,
    <<"pending", "canceled">>
}

FinalApprovalStates == {s \in ApprovalStates : \A t \in ApprovalStates : <<s, t>> \notin ApprovalMoves}

\* The step of one approval's state: it stays or takes an edge of the table.
ApprovalStep(s, t) == s = t \/ <<s, t>> \in ApprovalMoves

=============================================================================
