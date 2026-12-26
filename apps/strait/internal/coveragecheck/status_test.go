package coveragecheck

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMissingAndPartialRows(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-045 a missing row with a test named by its ID fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/new_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestNew(t *testing.T) {\n\tt.Run(\"ALPHA-003 now written\", func(t *testing.T) {})\n}\n")
		p := requireProblem(t, f.check(), RuleMissingTest, "alpha.md", "ALPHA-003", "update the row", "new_test.go:6")
		assert.Equal(t, RuleMissingTest, p.Rule)
	})

	t.Run("TOOL-045 a missing row with no test passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RuleMissingTest)
	})

	t.Run("TOOL-045 a partial row with a note after the mark passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Rows[1].Note = "asserts only the status code"
		a.Rows[1].Test = "internal/alpha/alpha_test.go:9 (unit)"
		f.write()
		requireNoRule(t, f.check(), RulePartialNote)
	})

	t.Run("TOOL-045 a partial row with a gap note in the Test cell passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RulePartialNote)
	})

	t.Run("TOOL-045 a partial row with no note fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[1].Test = "internal/alpha/alpha_test.go:9 (unit)"
		f.write()
		requireProblem(t, f.check(), RulePartialNote, "alpha.md", "ALPHA-002", "names what is missing")
	})

	t.Run("TOOL-045 an empty gap note does not count", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[1].Test = "internal/alpha/alpha_test.go:9 (unit); gap:"
		f.write()
		requireProblem(t, f.check(), RulePartialNote, "ALPHA-002")
	})

	t.Run("TOOL-045 a status without a mark fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Mark = "done"
		f.write()
		requireProblem(t, f.check(), RuleRowFormat, "BETA-001", "four status marks")
	})
}

func TestNotApplicableRows(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-046 a not-applicable row with a reason and a CODEOWNERS rule passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		res := f.check()
		requireNoRule(t, res, RuleNAReason)
		requireNoRule(t, res, RuleNAApproval)
	})

	t.Run("TOOL-046 a not-applicable row with no reason fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[3].Note = ""
		f.write()
		requireProblem(t, f.check(), RuleNAReason, "alpha.md", "ALPHA-004", "needs a reason")
	})

	t.Run("TOOL-046 an unreachable phrase in the Expected cell is a reason", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Rows[3].Note = ""
		a.Rows[3].Expected = "Not reachable: the table has no such column"
		f.write()
		requireNoRule(t, f.check(), RuleNAReason)
	})

	t.Run("TOOL-046 no CODEOWNERS file fails the approval check", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		require.NoError(t, os.Remove(filepath.Join(f.root, ".github", "CODEOWNERS")))
		requireProblem(t, f.check(), RuleNAApproval, "no CODEOWNERS file")
	})

	t.Run("TOOL-046 a CODEOWNERS rule without an owner fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile(".github/CODEOWNERS", "/coverage/\n")
		requireProblem(t, f.check(), RuleNAApproval, "CODEOWNERS", "gives the coverage directory an owner")
	})

	t.Run("TOOL-046 a CODEOWNERS file that never names the directory fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile(".github/CODEOWNERS", "/v2/ @founder\n")
		requireProblem(t, f.check(), RuleNAApproval, "gives the coverage directory an owner")
	})

	t.Run("TOOL-046 the approval check is skipped when no row is not applicable", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		a := f.spec("alpha")
		a.Rows = a.Rows[:3]
		f.write()
		require.NoError(t, os.Remove(filepath.Join(f.root, ".github", "CODEOWNERS")))
		requireNoRule(t, f.check(), RuleNAApproval)
	})

	t.Run("TOOL-046 an explicit CODEOWNERS path is used", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		require.NoError(t, os.Remove(filepath.Join(f.root, ".github", "CODEOWNERS")))
		f.writeFile("owners.txt", "coverage/ @founder\n")
		res := Check(Options{CoverageDir: f.coverage, SrcDir: f.src, CodeownersFile: filepath.Join(f.root, "owners.txt")})
		requireNoRule(t, res, RuleNAApproval)
	})

	t.Run("TOOL-046 CODEOWNERS pattern forms", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name string
			text string
			want bool
		}{
			{"leading slash directory", "/coverage/ @a", true},
			{"directory without slashes", "coverage @a", true},
			{"under docs", "/docs/coverage/ @a", true},
			{"glob under the directory", "/coverage/*.md @a", true},
			{"anywhere", "**/coverage @a", true},
			{"everything", "* @a", true},
			{"team owner", "/coverage/ @org/team", true},
			{"email owner", "/coverage/ founder@example.com", true},
			{"another directory", "/v2/ @a", false},
			{"comment only", "# /coverage/ @a", false},
			{"no owner", "/coverage/", false},
			{"later rule removes the owner", "/coverage/ @a\n/coverage/", false},
			{"later rule adds an owner", "/coverage/\n/coverage/ @a", true},
			{"trailing comment is not an owner", "/coverage/ # @a", false},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				assert.Equal(t, tt.want, codeownersCovers(tt.text, "coverage"))
			})
		}
	})
}
