package workflows

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// codeFrom builds code of unique step names from the bytes of a fuzz input: each byte is one step, its low bit
// the type.
func codeFrom(shape []byte) []codeItem {
	code := make([]codeItem, 0, len(shape))
	for i, b := range shape {
		item := runStep(fmt.Sprintf("s%d", i))
		if b&1 == 1 {
			item = sleepStep(item.name)
		}
		code = append(code, item)
	}
	return code
}

// FuzzMismatch is WFL-045: for code and a journal saved by it, a walk of the same code finds no change and meets
// every row, so the met of its first save matches the rows other claims saved; a rename, a removal or another
// type of a saved step is always found.
func FuzzMismatch(f *testing.F) {
	for _, seed := range []struct {
		shape        []byte
		saved, which uint8
		edit         uint8
	}{
		{[]byte{0, 1, 0}, 2, 0, 0},
		{[]byte{0, 0, 0, 0}, 4, 3, 1},
		{[]byte{1, 0, 1, 0, 1}, 3, 1, 2},
		{[]byte{0}, 1, 0, 1},
		{[]byte{0, 1, 1, 0, 0, 1, 0}, 5, 4, 0},
		{[]byte{1, 1}, 0, 0, 2},
	} {
		f.Add(seed.shape, seed.saved, seed.which, seed.edit)
	}
	f.Fuzz(func(t *testing.T, shape []byte, saved, which, edit uint8) {
		if len(shape) == 0 || len(shape) > 32 {
			return
		}
		code := codeFrom(shape)
		journal := rowsOf(code, int(saved)%(len(code)+1))
		same := walk(code, journal)
		require.False(t, same.changed, "identical code is never a change")
		require.Equal(t, len(journal), same.met)
		if len(journal) == 0 {
			return
		}
		at := int(which) % len(journal)
		changed := append([]codeItem(nil), code...)
		switch edit % 3 {
		case 0:
			changed[at] = runStep("renamed")
			changed[at].stepType = code[at].stepType
		case 1:
			changed = append(changed[:at:at], changed[at+1:]...)
		default:
			if code[at].stepType == domain.StepTypeRun {
				changed[at].stepType = domain.StepTypeSleep
			} else {
				changed[at].stepType = domain.StepTypeRun
			}
		}
		assert.True(t, walk(changed, journal).changed, "a saved step with no matching call is a change")
	})
}
