package approvals

import (
	"regexp"
	"slices"

	"strait/internal/store"
)

// Reason codes a person gives with an answer.
const (
	ReasonAsRequested   = "approved_as_requested"
	ReasonAfterReview   = "approved_after_review"
	ReasonException     = "approved_exception"
	ReasonNotNeeded     = "not_needed"
	ReasonTooRisky      = "too_risky"
	ReasonWrongInput    = "wrong_input"
	ReasonWrongTarget   = "wrong_target"
	ReasonAgainstPolicy = "against_policy"
	ReasonNeedsMoreInfo = "needs_more_info"
)

// Reason codes of an end no person gave. An answer cannot carry one.
const (
	ReasonTimedOut              = "timed_out"
	ReasonAutoApprovedOnTimeout = "auto_approved_on_timeout"
	ReasonRunEnded              = "run_ended"
	// ReasonStepSkipped and ReasonStepCompleted are for a pipeline step an operator
	// moved on without an answer.
	ReasonStepSkipped   = "step_skipped"
	ReasonStepCompleted = "step_completed"
)

const maxProjectReasonCodes = 100

var (
	approveReasons = []string{ReasonAsRequested, ReasonAfterReview, ReasonException}
	rejectReasons  = []string{
		ReasonNotNeeded, ReasonTooRisky, ReasonWrongInput, ReasonWrongTarget, ReasonAgainstPolicy, ReasonNeedsMoreInfo,
	}
	systemReasons = []string{
		ReasonTimedOut, ReasonAutoApprovedOnTimeout, ReasonRunEnded, ReasonStepSkipped, ReasonStepCompleted,
	}

	reasonCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{1,63}$`)
)

// ReasonCodes returns the built-in codes for the verdict.
func ReasonCodes(v Verdict) []string {
	if v == VerdictReject {
		return slices.Clone(rejectReasons)
	}
	return slices.Clone(approveReasons)
}

// checkReason accepts a built-in code for its own verdict, and a project's code
// for any.
func checkReason(v Verdict, code string, project []string) error {
	if code == "" {
		return invalid(ErrUnknownReasonCode, "a decision needs a reason code")
	}
	if slices.Contains(ReasonCodes(v), code) || slices.Contains(project, code) {
		return nil
	}
	return invalid(ErrUnknownReasonCode, "%q is not a reason code for %s", code, v)
}

func checkSettings(s store.ApprovalSettings) error {
	if len(s.ReasonCodes) > maxProjectReasonCodes {
		return invalid(ErrInvalidSettings, "at most %d reason codes", maxProjectReasonCodes)
	}
	seen := map[string]bool{}
	for _, code := range slices.Concat(approveReasons, rejectReasons, systemReasons) {
		seen[code] = true
	}
	for _, code := range s.ReasonCodes {
		if !reasonCodePattern.MatchString(code) {
			return invalid(ErrInvalidSettings, "reason code %q must be lower case letters, digits and underscores", code)
		}
		if seen[code] {
			return invalid(ErrInvalidSettings, "reason code %q is already in use", code)
		}
		seen[code] = true
	}
	return nil
}
