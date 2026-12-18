package tracelog

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lines(t *testing.T, l *Log) []string {
	t.Helper()
	out, err := l.JSONLines()
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

// A test changes a copy, so the run it recorded stays what the code did.
func TestChangedCopies(t *testing.T) {
	t.Parallel()
	var l Log
	l.See(State{"n": 0})
	for n, action := range []string{"Add", "Add", "Stop"} {
		require.NoError(t, l.Do(action, func() (State, error) { return State{"n": n + 1}, nil }))
	}
	recorded := lines(t, &l)

	assert.Equal(t, recorded[:2], lines(t, l.Until("Add")))
	assert.Equal(t, recorded, lines(t, l.Until("Gone")))
	changed := l.WithLast(2, func(state State) { state["n"] = 9 })
	assert.Equal(t, []string{
		recorded[0], recorded[1], `{"action":"Add","state":{"n":9}}`, `{"action":"Stop","state":{"n":9}}`,
	}, lines(t, changed))
	assert.Equal(t, recorded, lines(t, &l))
}
