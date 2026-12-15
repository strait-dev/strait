//go:build integration || crash

package workflows_test

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// The tests of who decides a group record what the store saved and what it answered, and check it against
// specs/workflowselect (a race) and specs/workflowall (a failFast all), for rule 3 of the TLA+ gate of P5.

// raceBranches are the branches of the race "fastest" in the names of workflowselect.
var raceBranches = map[string]int{"us": 1, "eu": 2}

// raceTrace records one race: winner is the branch the race row names, chose the winners the client was told.
type raceTrace struct {
	rec   *wftrace.Recorder
	chose []int
}

func newRaceTrace() *raceTrace {
	return &raceTrace{rec: wftrace.New(wftrace.Vars{}, wftrace.Set("winner", 0), wftrace.Set("chose", []any{}))}
}

// told records the winners the answers of saves gave the client.
func (r *raceTrace) told(t *testing.T, decidedBy ...string) {
	t.Helper()
	for _, by := range decidedBy {
		b, ok := raceBranches[by]
		require.True(t, ok, "no branch %q in the model", by)
		if !slices.Contains(r.chose, b) {
			r.chose = append(r.chose, b)
		}
	}
}

// choose records a save of the race row by the branch label: Choose of the model, with the winner the row names
// after it and the one the answer gave.
func (r *raceTrace) choose(t *testing.T, label, saved, answered string) {
	t.Helper()
	r.told(t, answered)
	require.NoError(t, r.rec.Record("Choose", []any{raceBranches[label]}, r.state(saved)...))
}

// see records the race after steps the test cannot order, such as a save in a process that was killed.
func (r *raceTrace) see(t *testing.T, saved string) {
	t.Helper()
	require.NoError(t, r.rec.See(r.state(saved)...))
}

func (r *raceTrace) state(saved string) []wftrace.Change {
	chose := make([]any, len(r.chose))
	for i, b := range r.chose {
		chose[i] = b
	}
	return []wftrace.Change{wftrace.Set("winner", raceBranches[saved]), wftrace.Set("chose", chose)}
}

// conform checks the race. A save of the race row follows a call and the step of its branch, which the store does
// not see: hidden is the most of those steps one line needs.
func (r *raceTrace) conform(t *testing.T, hidden int) {
	t.Helper()
	tracelog.Conform(t, r.rec.Log(), tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "workflowselect", "WorkflowSelect.tla"), Hidden: hidden,
	})
}

// allShape is the configuration of specs/workflowall for an all of n items, none held back by the limit, whose
// branches in mayFail may fail.
func allShape(t *testing.T, n int, mayFail ...int) string {
	t.Helper()
	dir := filepath.Join("..", "..", "specs", "workflowall")
	base, err := os.ReadFile(filepath.Join(dir, "WorkflowAll.cfg"))
	require.NoError(t, err)
	fails := make([]string, len(mayFail))
	for i, b := range mayFail {
		fails[i] = strconv.Itoa(b)
	}
	cfg := strings.NewReplacer(
		"N = 4\n", "N = "+strconv.Itoa(n)+"\n",
		"C = 2\n", "C = "+strconv.Itoa(n)+"\n",
		"MayFail = {2, 3}\n", "MayFail = {"+strings.Join(fails, ", ")+"}\n",
		"MayWait = {1}\n", "MayWait = {}\n",
	).Replace(string(base))
	for _, want := range []string{"N = " + strconv.Itoa(n) + "\n", "C = " + strconv.Itoa(n) + "\n", "MayWait = {}\n"} {
		require.Contains(t, cfg, want, "the configuration of specs/workflowall changed its shape")
	}
	path := filepath.Join(t.TempDir(), "WorkflowAllShape.cfg")
	require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))
	return path
}

// conformAll checks a recorded all against specs/workflowall with the configuration cfg.
func conformAll(t *testing.T, rec *wftrace.Recorder, cfg string, hidden int) {
	t.Helper()
	tracelog.Conform(t, rec.Log(), tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "workflowall", "WorkflowAll.tla"), Config: cfg, Hidden: hidden,
	})
}
