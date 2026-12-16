package workflows

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The old code a, b, c, and the new code that puts n in place of b behind step.patched("v2").
var (
	patchedCode = []codeItem{runStep("a"), patchOf("v2", []codeItem{runStep("n")}, []codeItem{runStep("b")}), runStep("c")}
	markerRow   = journalRow{name: "v2", stepType: domain.StepTypePatched}
)

func TestPatchedRows(t *testing.T) {
	t.Parallel()
	t.Run("WFL-107 a new run takes the new way and saves the marker first", func(t *testing.T) {
		t.Parallel()
		result := walk(patchedCode, rowsOf(patchedCode, 1))
		assert.Equal(t, []string{"/v2#0"}, result.next, "the marker is saved before the code goes on")
		assert.False(t, result.changed)
		withMarker := rowsOf(patchedCode, 2)
		require.Contains(t, withMarker, markerRow)
		again := walk(patchedCode, withMarker)
		assert.Equal(t, map[string]bool{"/v2": true}, again.patched)
		assert.Equal(t, []string{"/n#0"}, again.next)
	})

	t.Run("WFL-108 a run that passed the point on the old code keeps the old way and finishes", func(t *testing.T) {
		t.Parallel()
		journal := rowsOf(oldCode, 3) // a, b and c, saved before the patch existed.
		result := walk(patchedCode, journal)
		assert.Equal(t, map[string]bool{"/v2": false}, result.patched)
		assert.False(t, result.changed)
		assert.Empty(t, result.next, "the run finishes on the old way")
		assert.Equal(t, len(journal), result.met)
	})

	t.Run("WFL-109 a waiting run that has not reached the point takes the new way", func(t *testing.T) {
		t.Parallel()
		code := []codeItem{runStep("a"), sleepStep("nap"), patchOf("v2", []codeItem{runStep("n")}, []codeItem{runStep("b")})}
		journal := []journalRow{{name: "a", stepType: domain.StepTypeRun}, {name: "nap", stepType: domain.StepTypeSleep}}
		result := walk(code, journal)
		assert.Equal(t, []string{"/v2#0"}, result.next)
		withMarker := append(append(make([]journalRow, 0, len(journal)+1), journal...), markerRow)
		assert.Equal(t, map[string]bool{"/v2": true}, walk(code, withMarker).patched)
	})

	t.Run("WFL-111 two markers are decided and saved each on its own", func(t *testing.T) {
		t.Parallel()
		code := []codeItem{
			runStep("a"),
			patchOf("p1", []codeItem{runStep("n1")}, nil),
			patchOf("p2", []codeItem{runStep("n2")}, nil),
		}
		journal := rowsOf(code, 10)
		assert.Contains(t, journal, journalRow{name: "p1", stepType: domain.StepTypePatched})
		assert.Contains(t, journal, journalRow{name: "p2", stepType: domain.StepTypePatched})
		result := walk(code, journal)
		assert.Equal(t, map[string]bool{"/p1": true, "/p2": true}, result.patched)
		assert.False(t, result.changed)
	})

	t.Run("WFL-112 a change no marker covers still ends the run code_changed", func(t *testing.T) {
		t.Parallel()
		journal := rowsOf(oldCode, 3)
		code := []codeItem{runStep("renamed"), patchOf("v2", []codeItem{runStep("n")}, []codeItem{runStep("b")}), runStep("c")}
		assert.True(t, walk(code, journal).changed)
		requireCodeChanged(t, endOf(t, changedEnd(), store.WorkflowCallState{}))
	})

	t.Run("WFL-114 a marker removed from the code while old runs hold it is a change", func(t *testing.T) {
		t.Parallel()
		journal := rowsOf(patchedCode, 4) // a, the marker, n and c.
		require.Contains(t, journal, markerRow)
		withoutPatch := []codeItem{runStep("a"), runStep("n"), runStep("c")}
		result := walk(withoutPatch, journal)
		assert.True(t, result.changed, "the marker row is not met")
		requireCodeChanged(t, endOf(t, changedEnd(), store.WorkflowCallState{}))
	})

	t.Run("WFL-115 a marker in a branch of an all belongs to its branch, in any order", func(t *testing.T) {
		t.Parallel()
		branch := func() []codeItem {
			return []codeItem{patchOf("v2", []codeItem{runStep("n")}, []codeItem{runStep("b")})}
		}
		code := []codeItem{allOf("g", map[string][]codeItem{"x": branch(), "y": branch()})}
		// Branch x ran on the old code; branch y had not started.
		journal := make([]journalRow, 0, 2)
		journal = append(journal, journalRow{branch: "g:0:x", name: "b", stepType: domain.StepTypeRun})
		result := walk(code, journal)
		assert.Equal(t, map[string]bool{"g:0:x/v2": false}, result.patched, "a row of another branch does not count")
		assert.Equal(t, []string{"g:0:y/v2#0"}, result.next)
		journal = append(journal, journalRow{branch: "g:0:y", name: "v2", stepType: domain.StepTypePatched})
		for range 3 {
			assert.Equal(t, map[string]bool{"g:0:x/v2": false, "g:0:y/v2": true}, walk(code, journal).patched)
		}
	})
}

func TestPatchedMarkerForm(t *testing.T) {
	t.Parallel()
	marker := func() StepWrite {
		return StepWrite{Name: "v2", Type: string(domain.StepTypePatched), State: StepCompleted}
	}
	t.Run("WFL-107 a marker is saved as a completed step with counter 0 and no result", func(t *testing.T) {
		t.Parallel()
		step := marker()
		assert.Nil(t, checkStep(&step, "steps[0]", false))
	})
	t.Run("a marker with another counter is refused, so one id has one answer in a branch", func(t *testing.T) {
		t.Parallel()
		step := marker()
		step.Counter = 1
		err := checkStep(&step, "steps[0]", false)
		require.NotNil(t, err)
		assert.Equal(t, CodeBadRequest, err.Code)
	})
	t.Run("a marker with a result is refused", func(t *testing.T) {
		t.Parallel()
		step := marker()
		step.Result = []byte(`true`)
		require.NotNil(t, checkStep(&step, "steps[0]", false))
	})
	t.Run("a marker is never failed or waiting", func(t *testing.T) {
		t.Parallel()
		for _, state := range []string{StepFailed, StepWaiting, StepRunning} {
			step := marker()
			step.State = state
			require.NotNil(t, checkStep(&step, "steps[0]", false), state)
		}
	})
}
