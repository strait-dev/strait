package runs_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/runs"
	"strait/internal/store"
)

func TestReplayRequest_Validate(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		req   runs.ReplayRequest
		valid bool
	}{
		"start":                 {runs.ReplayRequest{From: runs.ReplayFromStart}, true},
		"unfinished":            {runs.ReplayRequest{From: runs.ReplayFromUnfinished}, true},
		"step":                  {runs.ReplayRequest{From: runs.ReplayFromStep, Step: "charge"}, true},
		"nothing":               {runs.ReplayRequest{}, false},
		"unknown":               {runs.ReplayRequest{From: "middle"}, false},
		"step without a name":   {runs.ReplayRequest{From: runs.ReplayFromStep}, false},
		"start with a step":     {runs.ReplayRequest{From: runs.ReplayFromStart, Step: "charge"}, false},
		"a negative version":    {runs.ReplayRequest{From: runs.ReplayFromStart, Version: -1}, false},
		"a negative checkpoint": {runs.ReplayRequest{From: runs.ReplayFromStart, Checkpoint: -1}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := c.req.Validate()
			if c.valid {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, runs.ErrInvalidReplay)
		})
	}
}

func TestRequest_CancelReason(t *testing.T) {
	t.Parallel()
	assert.Equal(t, runs.DefaultCancelReason, runs.Request{Reason: "  "}.CancelReason())
	assert.Equal(t, "late", runs.Request{Reason: " late "}.CancelReason())
}

func TestControls_ALongReasonIsRefusedBeforeAnyRead(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope("project")
	require.NoError(t, err)
	// Controls without a store panic when they read.
	var controls runs.Controls
	long := runs.Request{Reason: strings.Repeat("x", runs.MaxReasonLen+1)}

	_, err = controls.Cancel(t.Context(), scope, "run", long)
	require.ErrorIs(t, err, runs.ErrReasonTooLong)
	_, err = controls.CancelAll(t.Context(), scope, []string{"run"}, long)
	require.ErrorIs(t, err, runs.ErrReasonTooLong)
}

func TestControls_NeedEveryPart(t *testing.T) {
	t.Parallel()
	_, err := runs.NewControls(runs.ControlsConfig{})
	require.Error(t, err)
	_, err = runs.NewJobKind(runs.JobKindConfig{})
	require.Error(t, err)
}
