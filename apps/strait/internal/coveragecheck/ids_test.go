package coveragecheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIDs(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-040 a duplicate ID fails and names the first line", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		dup := a.Rows[0]
		a.Rows = append(a.Rows, dup)
		f.write()
		requireProblem(t, f.check(), RuleIDDuplicate, "alpha.md", "ALPHA-001", "duplicate ID, first used on line")
	})

	t.Run("TOOL-040 a row with another file's prefix fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Rows[3].ID = "BETA-004"
		f.write()
		requireProblem(t, f.check(), RuleIDPrefix, "alpha.md", "BETA-004", "belongs to beta.md")
	})

	t.Run("TOOL-040 a prefix missing from conventions.md fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].ID = "OMEGA-001"
		f.write()
		res := f.check()
		requireProblem(t, res, RuleIDPrefix, "beta.md", "OMEGA", "not in the list in conventions.md")
	})

	t.Run("TOOL-040 a gap in the numbers is allowed", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Rows[1].ID = "ALPHA-017"
		a.Retired = []string{"ALPHA-002"}
		f.write()
		res := f.check()
		requireNoRule(t, res, RuleIDDuplicate)
		requireNoRule(t, res, RuleIDPrefix)
		requireNoRule(t, res, RuleIDRetired)
	})

	t.Run("TOOL-040 a retired ID found in the matrix again fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Retired = []string{"ALPHA-003"}
		f.write()
		requireProblem(t, f.check(), RuleIDRetired, "alpha.md", "ALPHA-003", "must not be used again")
	})

	t.Run("TOOL-040 a retired ID with the wrong prefix fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Retired = []string{"BETA-009"}
		f.write()
		requireProblem(t, f.check(), RuleIDPrefix, "alpha.md", "retired ID", "BETA-009")
	})

	t.Run("TOOL-040 an ID retired twice fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Retired = []string{"ALPHA-009", "ALPHA-009"}
		f.write()
		requireProblem(t, f.check(), RuleIDDuplicate, "ALPHA-009", "retired twice")
	})

	t.Run("TOOL-040 a second prefix is allowed when no other file owns it", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows = append(f.spec("beta").Rows, rowSpec{
			ID: "DELTA-001", Scenario: "s", Expected: "ok", Phase: "P2", V2: "new", Mark: markMissing, Note: "new", Test: "none",
		})
		f.write()
		requireClean(t, f.check())
	})

	t.Run("TOOL-040 two files with the same main prefix fail", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.specs = append(f.specs, &matrixSpec{Name: "gamma", Rows: []rowSpec{
			{ID: "ALPHA-050", Scenario: "s", Expected: "ok", Phase: "P2", V2: "new", Mark: markMissing, Note: "new", Test: "none"},
		}})
		f.write()
		requireProblem(t, f.check(), RuleIDPrefix, "gamma.md", "already the main prefix of alpha.md")
	})

	t.Run("TOOL-040 a cell that is not an ID is a format problem", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].ID = "first"
		f.write()
		requireProblem(t, f.check(), RuleRowFormat, "beta.md", `"first" is not a scenario ID`)
	})

	t.Run("TOOL-040 the prefix is the one most rows use", func(t *testing.T) {
		t.Parallel()

		rows := []Row{{ID: "A-001"}, {ID: "B-001"}, {ID: "B-002"}}
		assert.Equal(t, "B", dominantPrefix(rows))
		assert.Empty(t, dominantPrefix(nil))
	})
}
