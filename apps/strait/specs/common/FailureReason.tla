----------------------------- MODULE FailureReason ----------------------------
(***************************************************************************)
(* The failure-reason rule of the run table, once. A failed or             *)
(* dead_letter run carries one reason and every other run carries none;    *)
(* code_changed goes with dead_letter only. A step of the journal carries  *)
(* a reason only when it failed.                                           *)
(*                                                                         *)
(* TestSpecsFailureReasonMatchesDomain (internal/domain/                   *)
(* specs_failurereason_test.go) compares these sets with                   *)
(* domain.CheckRunFailureReason, domain.CheckStepFailureReason and the     *)
(* CHECK constraints of the runs table (migration 000004). Keep each set   *)
(* on the line of its definition: that test reads this file.               *)
(***************************************************************************)

FailureReasons == {"job_error", "system_error", "crash", "non_retryable", "unreachable", "code_changed"}

\* runs_failure_reason_state_check: the run states that carry a reason.
RunReasonStates == {"failed", "dead_letter"}

\* runs_code_changed_check: reasons that only a dead_letter run carries.
DeadLetterOnlyReasons == {"code_changed"}

\* CheckStepFailureReason: the journal step states that carry a reason.
StepReasonStates == {"failed"}

\* "none" stands for a NULL reason.
RunReasonOK(s, r) ==
    IF s \in RunReasonStates
       THEN r \in FailureReasons /\ (r \in DeadLetterOnlyReasons => s = "dead_letter")
       ELSE r = "none"

StepReasonOK(s, r) ==
    IF s \in StepReasonStates THEN r \in FailureReasons ELSE r = "none"

=============================================================================
