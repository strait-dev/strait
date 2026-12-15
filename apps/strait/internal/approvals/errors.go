package approvals

import (
	"errors"
	"fmt"
)

// The refusals of this module. Each one leaves the approval as it was.
var (
	// ErrApprovalNotFound means the project has no approval with the id, or none
	// the caller may know of.
	ErrApprovalNotFound = errors.New("approval not found")
	// ErrNotApprover means the caller may not give this answer.
	ErrNotApprover = errors.New("not an approver of this approval")
	// ErrAlreadyDecided means the approval has its answer, or was canceled.
	ErrAlreadyDecided = errors.New("approval is already decided")
	// ErrExpired means the time to answer has passed.
	ErrExpired = errors.New("approval has expired")
	// ErrUnknownReasonCode means the reason code is missing, or is not one the
	// project knows for this answer.
	ErrUnknownReasonCode = errors.New("unknown reason code")
	// ErrInvalidEdit means the edit cannot be applied.
	ErrInvalidEdit = errors.New("edit is not valid")
	// ErrInvalidRoute means a route cannot be saved as it is.
	ErrInvalidRoute = errors.New("approval route is not valid")
	// ErrInvalidRequest means an approval cannot be asked for as it is.
	ErrInvalidRequest = errors.New("approval request is not valid")
	// ErrInvalidSettings means the settings cannot be saved as they are.
	ErrInvalidSettings = errors.New("approval settings are not valid")
	// ErrRouteNotFound means the project has no live route with the id.
	ErrRouteNotFound = errors.New("approval route not found")
)

// hiddenRefusalError is ErrNotApprover for a caller who must not learn that the
// approval exists. It reads exactly as a missing approval does, and is both
// errors to the code that handles it, so whoever answers a request with the
// message or with the not-found status gives nothing away.
type hiddenRefusalError struct{}

func (hiddenRefusalError) Error() string { return ErrApprovalNotFound.Error() }

func (hiddenRefusalError) Is(target error) bool {
	return target == ErrApprovalNotFound || target == ErrNotApprover
}

func invalid(kind error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", kind, fmt.Sprintf(format, args...))
}
