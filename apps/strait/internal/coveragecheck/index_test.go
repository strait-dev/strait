package coveragecheck

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndex(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-042 an index that equals the files passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RuleIndex)
	})

	t.Run("TOOL-042 a wrong row count prints both numbers", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| [alpha](alpha.md) | alpha | 4 |", "| [alpha](alpha.md) | alpha | 5 |")
		requireProblem(t, f.check(), RuleIndex, "README.md", "alpha: rows is 5 in the index but 4 in alpha.md")
	})

	t.Run("TOOL-042 a wrong status count fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| [beta](beta.md) | beta | 1 | 1 | 0 | 0 | 0 |", "| [beta](beta.md) | beta | 1 | 0 | 0 | 1 | 0 |")
		requireProblem(t, f.check(), RuleIndex, "beta: covered count is 0 in the index but 1")
		requireProblem(t, f.check(), RuleIndex, "beta: missing count is 1 in the index but 0")
	})

	t.Run("TOOL-042 a wrong coverage percent fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| [beta](beta.md) | beta | 1 | 1 | 0 | 0 | 0 | 100% |", "| [beta](beta.md) | beta | 1 | 1 | 0 | 0 | 0 | 90% |")
		requireProblem(t, f.check(), RuleIndex, "beta: coverage percent is 90 in the index but 100")
	})

	t.Run("TOOL-042 a wrong open question count fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| 33% | 2 |", "| 33% | 3 |")
		requireProblem(t, f.check(), RuleIndex, "alpha: open questions is 3 in the index but 2")
	})

	t.Run("TOOL-042 a wrong phase list fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| P2 2, P3 2 |", "| P2 3, P3 1 |")
		requireProblem(t, f.check(), RuleIndex, "alpha: rows by phase is P2 3, P3 1 in the index but P2 2, P3 2")
	})

	t.Run("TOOL-042 a file that is not in the index fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.specs = append(f.specs, &matrixSpec{Name: "gamma", Rows: []rowSpec{
			{ID: "GAMMA-001", Scenario: "s", Expected: "ok", Phase: "P2", V2: "new", Mark: markMissing, Note: "new", Test: "none"},
		}})
		f.write()
		f.edit("coverage/README.md", "| [gamma](gamma.md) | gamma | 1 | 0 | 0 | 1 | 0 | 0% | 0 | P2 1 |\n", "")
		requireProblem(t, f.check(), RuleIndex, "README.md", "gamma.md is not listed in the index")
	})

	t.Run("TOOL-042 an entry for a file that does not exist fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| [beta](beta.md)", "| [ghost](ghost.md) | ghost | 1 | 1 | 0 | 0 | 0 | 100% | 0 | P2 1 |\n| [beta](beta.md)")
		requireProblem(t, f.check(), RuleIndex, "ghost.md is listed but the file does not exist")
	})

	t.Run("TOOL-042 a wrong totals line fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| 5 | 2 | 1 | 1 | 1 |", "| 6 | 2 | 1 | 1 | 1 |")
		requireProblem(t, f.check(), RuleIndex, "totals: rows is 6 in the index but 5 across the matrices")
	})

	t.Run("TOOL-042 a wrong by-phase table fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "| P2 | 3 | 2 | 1 |", "| P2 | 3 | 0 | 3 |")
		requireProblem(t, f.check(), RuleIndex, "by phase: P2 covered is 0 in the index but 2")
		requireProblem(t, f.check(), RuleIndex, "by phase: P2 work left is 3 in the index but 1")
	})

	t.Run("TOOL-042 an index without a Totals section is reported", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.edit("coverage/README.md", "## Totals", "## Something")
		requireProblem(t, f.check(), RuleIndex, `no "Totals" section`)
	})

	t.Run("TOOL-042 a missing README is reported", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		require.NoError(t, os.Remove(filepath.Join(f.coverage, "README.md")))
		requireProblem(t, f.check(), RuleIndex, "README.md (the index) is missing")
	})
}
