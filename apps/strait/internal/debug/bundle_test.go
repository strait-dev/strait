package debug

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// partOf is a part that gives rows and then err, if there is one.
func partOf[T any](err error, rows ...T) store.DebugPart[T] {
	return store.DebugPart[T]{Stored: len(rows), Rows: func(yield func(T, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
		if err != nil {
			var none T
			yield(none, err)
		}
	}}
}

func asStored(row any) any { return row }

func bundleParts() *store.DebugBundleParts {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return &store.DebugBundleParts{
		Head: domain.DebugBundle{
			ReadAt: at, Kind: domain.RunKindJob, Run: &domain.JobRun{ID: "run-1", Status: domain.RunStateRunning}, InProgress: true,
		},
		Attempts: partOf[domain.RunAttempt](nil), Steps: partOf[domain.WorkflowJournalStep](nil),
		StepRuns: partOf[domain.PipelineStepRun](nil), StepDecisions: partOf[domain.PipelineStepDecision](nil),
		Events:  partOf(nil, domain.RunEvent{ID: "1", Message: "first", CreatedAt: at}, domain.RunEvent{ID: "2", Message: "second", CreatedAt: at}),
		Outputs: partOf[domain.RunOutput](nil), Checkpoints: partOf[domain.RunCheckpoint](nil),
		ResourceSnapshots: partOf[domain.RunResourceSnapshot](nil),
	}
}

func decodeBundle(t *testing.T, text []byte) domain.DebugBundle {
	t.Helper()
	var bundle domain.DebugBundle
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&bundle), string(text))
	return bundle
}

type failingWriter struct{ left int }

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.left -= len(p); w.left < 0 {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}

func TestWriteBundle(t *testing.T) {
	t.Parallel()
	r := redactorFor(t, Policy{Reader: ReaderProject, Key: testKey(t)})

	t.Run("DBG-020 a part with no rows is an empty list", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		require.NoError(t, WriteBundle(&out, bundleParts(), r, asStored))
		bundle := decodeBundle(t, out.Bytes())
		assert.Equal(t, "second", bundle.Events[1].Message)
		assert.True(t, bundle.InProgress)
		for _, part := range []string{
			"attempts", "steps", "step_runs", "step_decisions", "outputs", "checkpoints", "resource_snapshots", "truncated", "notes",
		} {
			assert.Contains(t, out.String(), `"`+part+`":[]`)
		}
	})

	t.Run("DBG-014 the text has the same fields as a domain.DebugBundle", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		require.NoError(t, WriteBundle(&out, bundleParts(), r, asStored))
		typed, err := json.Marshal(decodeBundle(t, out.Bytes()))
		require.NoError(t, err)
		assert.JSONEq(t, string(typed), out.String())
	})

	t.Run("DBG-038 a part that fails ends in an error and no whole document", func(t *testing.T) {
		t.Parallel()
		broken := errors.New("connection lost")
		parts := bundleParts()
		parts.Events = partOf(broken, domain.RunEvent{ID: "1", Message: "first"})
		var out bytes.Buffer
		require.ErrorIs(t, WriteBundle(&out, parts, r, asStored), broken)
		assert.False(t, json.Valid(out.Bytes()))
		assert.NotContains(t, out.String(), "outputs", "nothing is read after the error")
	})

	t.Run("DBG-041 a writer that fails ends the bundle wherever it happens", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		require.NoError(t, WriteBundle(&out, bundleParts(), r, asStored))
		for size := range out.Len() {
			require.ErrorContains(t, WriteBundle(&failingWriter{left: size}, bundleParts(), r, asStored), "disk full")
		}
	})

	t.Run("DBG-019 rows past the size of a bundle are left out of every later part and named", func(t *testing.T) {
		t.Parallel()
		parts := bundleParts()
		parts.Outputs = partOf(nil, domain.RunOutput{ID: "o", OutputKey: "k", Value: json.RawMessage(`"` + strings.Repeat("x", 500) + `"`)})
		parts.Checkpoints = partOf(nil, domain.RunCheckpoint{ID: "c"})
		var out bytes.Buffer
		require.NoError(t, writeBundle(&out, parts, r, asStored, 500))
		bundle := decodeBundle(t, out.Bytes())
		assert.Len(t, bundle.Events, 2)
		assert.Empty(t, bundle.Outputs)
		assert.Empty(t, bundle.Checkpoints)
		assert.Equal(t, []domain.DebugTruncation{
			{Part: "outputs", LeftOut: 1, Reason: domain.DebugTruncatedSize},
			{Part: "checkpoints", LeftOut: 1, Reason: domain.DebugTruncatedSize},
		}, bundle.Truncated)
	})

	t.Run("DBG-009 events the timeline never stored are counted", func(t *testing.T) {
		t.Parallel()
		parts := bundleParts()
		parts.Events.Dropped = 7
		var out bytes.Buffer
		require.NoError(t, WriteBundle(&out, parts, r, asStored))
		assert.Equal(t, []domain.DebugTruncation{{Part: "events", LeftOut: 7, Reason: domain.DebugTruncatedTimelineFull}},
			decodeBundle(t, out.Bytes()).Truncated)
	})

	t.Run("a bundle without its run is refused", func(t *testing.T) {
		t.Parallel()
		parts := bundleParts()
		parts.Head.Run = nil
		var out bytes.Buffer
		require.Error(t, WriteBundle(&out, parts, r, asStored))
		assert.Zero(t, out.Len())
	})
}
