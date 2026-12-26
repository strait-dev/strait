package workflows

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzPatchedAnswerStays is WFL-110: a run that began on the old code and then runs the patched code gets one
// answer from step.patched for its whole life, however often it is replayed.
func FuzzPatchedAnswerStays(f *testing.F) {
	for saved := range uint8(4) {
		f.Add(saved)
	}
	f.Fuzz(func(t *testing.T, saved uint8) {
		journal := rowsOf(oldCode, int(saved)%4)
		answer, answered := false, false
		for range 10 {
			result := walk(patchedCode, journal)
			require.False(t, result.changed)
			if got, ok := result.patched["/v2"]; ok {
				if answered {
					require.Equal(t, answer, got, "step.patched changed its answer")
				}
				answer, answered = got, true
			}
			if len(result.next) == 0 {
				break
			}
			journal = append(journal, rowFor(patchedCode, result.next[0]))
		}
		require.True(t, answered)
		// Ten more replays of the finished journal give the same answer.
		for range 10 {
			require.Equal(t, answer, walk(patchedCode, journal).patched["/v2"])
		}
	})
}
