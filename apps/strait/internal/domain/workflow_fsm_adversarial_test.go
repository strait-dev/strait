package domain

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// allWorkflowRunStatuses enumerates every WorkflowRunStatus constant.
var allWorkflowRunStatuses = []WorkflowRunStatus{
	WfStatusPending,
	WfStatusRunning,
	WfStatusPaused,
	WfStatusCompleted,
	WfStatusFailed,
	WfStatusTimedOut,
	WfStatusCanceled,
}

func TestWorkflowFSM_ExhaustiveMatrix(t *testing.T) {
	t.Parallel()

	for _, from := range allWorkflowRunStatuses {
		for _, to := range allWorkflowRunStatuses {
			t.Run(fmt.Sprintf("%s->%s", from, to), func(t *testing.T) {
				t.Parallel()
				err := ValidateWorkflowTransition(from, to)

				// Determine expected result from the map.
				allowed := false
				if targets, ok := validWorkflowTransitions[from]; ok {
					allowed = slices.Contains(targets, to)
				}
				require.False(t,
					allowed &&
						err !=
							nil)
				require.False(t,
					!allowed &&
						err ==
							nil)
			})
		}
	}
}

func TestWorkflowFSM_UnknownStatus(t *testing.T) {
	t.Parallel()

	err := ValidateWorkflowTransition(WorkflowRunStatus("imaginary"), WfStatusRunning)
	require.Error(t,
		err)

	var unknownErr *UnknownValueError
	require.ErrorAs(t,
		err, &unknownErr,
	)

	err = ValidateWorkflowTransition(WfStatusPending, WorkflowRunStatus("imaginary"))
	require.Error(t,
		err)

	var transErr *InvalidTransitionError
	require.ErrorAs(t,
		err, &transErr)
}

func FuzzWorkflowFSMTransition(f *testing.F) {
	for _, s := range allWorkflowRunStatuses {
		for _, s2 := range allWorkflowRunStatuses {
			f.Add(string(s), string(s2))
		}
	}
	f.Add("", "")
	f.Add("bogus", "running")

	f.Fuzz(func(_ *testing.T, from, to string) {
		// Must not panic.
		_ = ValidateWorkflowTransition(WorkflowRunStatus(from), WorkflowRunStatus(to))
	})
}

func TestValidateScopes_EmptySlice(t *testing.T) {
	t.Parallel()

	err := ValidateScopes([]string{})
	require.NoError(t, err)

	err = ValidateScopes(nil)
	require.NoError(t, err)
}

func TestValidateScopes_DuplicateScopes(t *testing.T) {
	t.Parallel()

	// Duplicate valid scopes should still pass.
	err := ValidateScopes([]string{ScopeJobsRead, ScopeJobsRead, ScopeJobsRead})
	require.NoError(t, err)

	// Duplicate invalid scopes should fail.
	err = ValidateScopes([]string{"fake:scope", "fake:scope"})
	require.Error(t,
		err)
}

func FuzzValidateScopesAdversarial(f *testing.F) {
	f.Add("jobs:read")
	f.Add("*")
	f.Add("")
	f.Add("\x00")
	f.Add("jobs:read,runs:write")
	f.Add("../../../etc/passwd")
	f.Add("a]b[c")

	f.Fuzz(func(_ *testing.T, scope string) {
		// Must not panic.
		_ = ValidateScopes([]string{scope})
		_ = HasScope([]string{scope}, ScopeJobsRead)
	})
}
