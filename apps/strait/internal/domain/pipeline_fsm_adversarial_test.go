package domain

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// allPipelineRunStatuses enumerates every PipelineRunStatus constant.
var allPipelineRunStatuses = []PipelineRunStatus{
	WfStatusRunning,
	WfStatusPaused,
	WfStatusCompleted,
	WfStatusFailed,
	WfStatusTimedOut,
	WfStatusCanceled,
}

func TestPipelineFSM_ExhaustiveMatrix(t *testing.T) {
	t.Parallel()

	for _, from := range allPipelineRunStatuses {
		for _, to := range allPipelineRunStatuses {
			t.Run(fmt.Sprintf("%s->%s", from, to), func(t *testing.T) {
				t.Parallel()
				err := ValidatePipelineTransition(from, to)

				// Determine expected result from the map.
				allowed := false
				if targets, ok := validPipelineTransitions[from]; ok {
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

func TestPipelineFSM_UnknownStatus(t *testing.T) {
	t.Parallel()

	err := ValidatePipelineTransition(PipelineRunStatus("imaginary"), WfStatusRunning)
	require.Error(t,
		err)

	var unknownErr *UnknownValueError
	require.ErrorAs(t,
		err, &unknownErr,
	)

	err = ValidatePipelineTransition(WfStatusRunning, PipelineRunStatus("imaginary"))
	require.Error(t,
		err)

	var transErr *InvalidTransitionError
	require.ErrorAs(t,
		err, &transErr)
}

func FuzzPipelineFSMTransition(f *testing.F) {
	for _, s := range allPipelineRunStatuses {
		for _, s2 := range allPipelineRunStatuses {
			f.Add(string(s), string(s2))
		}
	}
	f.Add("", "")
	f.Add("bogus", "running")

	f.Fuzz(func(_ *testing.T, from, to string) {
		// Must not panic.
		_ = ValidatePipelineTransition(PipelineRunStatus(from), PipelineRunStatus(to))
	})
}

func TestValidatePermissions_EmptySlice(t *testing.T) {
	t.Parallel()

	err := ValidatePermissions([]string{})
	require.NoError(t, err)

	err = ValidatePermissions(nil)
	require.NoError(t, err)
}

func TestValidatePermissions_DuplicateScopes(t *testing.T) {
	t.Parallel()

	// Duplicate valid scopes should still pass.
	err := ValidatePermissions([]string{PermissionJobsRead, PermissionJobsRead, PermissionJobsRead})
	require.NoError(t, err)

	// Duplicate invalid scopes should fail.
	err = ValidatePermissions([]string{"fake:scope", "fake:scope"})
	require.Error(t,
		err)
}

func FuzzValidatePermissionsAdversarial(f *testing.F) {
	f.Add("jobs:read")
	f.Add("*")
	f.Add("")
	f.Add("\x00")
	f.Add("jobs:read,runs:write")
	f.Add("../../../etc/passwd")
	f.Add("a]b[c")

	f.Fuzz(func(_ *testing.T, scope string) {
		// Must not panic.
		_ = ValidatePermissions([]string{scope})
		_ = HasScope([]string{scope}, PermissionJobsRead)
	})
}
