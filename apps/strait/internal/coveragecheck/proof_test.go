package coveragecheck

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProof(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-043 a covered row that cites a test carrying its ID passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireNoRule(t, f.check(), RuleProof)
		requireNoRule(t, f.check(), RuleProofID)
	})

	t.Run("TOOL-043 a covered row that cites no test fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "planned: internal/beta/beta_test.go (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "beta.md", "BETA-001", "names none")
	})

	t.Run("TOOL-043 a cited file that does not exist fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "internal/beta/gone_test.go:5 (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "internal/beta/gone_test.go", "does not exist")
	})

	t.Run("TOOL-043 a line outside every test function fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "internal/beta/beta_test.go:1 (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "beta_test.go:1 is not inside a test function")
	})

	t.Run("TOOL-043 a cite without a line fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "internal/beta/beta_test.go (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "without a line number")
	})

	t.Run("TOOL-043 a test that does not carry the ID fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = f.cite("internal/alpha/alpha_test.go", "plain name", "unit")
		f.write()
		requireProblem(t, f.check(), RuleProofID, "BETA-001", "no cited test carries the ID")
	})

	t.Run("TOOL-043 a subtest name carries the ID", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[0].Test = "internal/alpha/alpha_test.go:6 (unit)"
		f.write()
		requireNoRule(t, f.check(), RuleProofID)
	})

	t.Run("TOOL-043 an ID that is only the start of a longer number does not match", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/beta/beta_test.go", "package beta\n\nimport \"testing\"\n\nfunc TestBETA0011_Other(t *testing.T) {}\n")
		requireProblem(t, f.check(), RuleProofID, "BETA-001")
	})

	t.Run("TOOL-043 a scenario table at package level carries the ID", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		src := "package beta\n\nimport \"testing\"\n\nvar titles = map[string]string{\n\t\"x\": \"BETA-001 named in a table\",\n}\n\nfunc TestTitles(t *testing.T) {}\n"
		f.writeFile("src/internal/beta/beta_test.go", src)
		f.spec("beta").Rows[0].Test = "internal/beta/beta_test.go:6 (unit)"
		f.write()
		res := f.check()
		requireNoRule(t, res, RuleProof)
		requireNoRule(t, res, RuleProofID)
	})

	t.Run("TOOL-043 a test of another repository without a line fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "`strait-dev/strait-ts: test/a.test.ts` (sdk)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "without a line number")
	})

	t.Run("TOOL-043 only a covered row is held to the proof check", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[1].Test = "internal/alpha/gone_test.go:1 (unit); gap: later"
		f.write()
		requireNoRule(t, f.check(), RuleProof)
	})
}

func TestOrphanIDs(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-044 a test that names a missing row is an orphan", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/more_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Run(\"ALPHA-999 nobody wrote this row\", func(t *testing.T) {})\n}\n")
		p := requireProblem(t, f.check(), RuleOrphanID, "ALPHA-999", "no row in any matrix")
		assert.Contains(t, p.File, "more_test.go")
		assert.Equal(t, 6, p.Line)
	})

	t.Run("TOOL-044 a function name that carries an unknown ID is an orphan", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/more_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestALPHA998_Named(t *testing.T) {}\n")
		requireProblem(t, f.check(), RuleOrphanID, "ALPHA-998")
	})

	t.Run("TOOL-044 a retired ID in a test name is reported", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Retired = []string{"ALPHA-070"}
		f.write()
		f.writeFile("src/internal/alpha/more_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Run(\"ALPHA-070 was retired\", func(t *testing.T) {})\n}\n")
		requireProblem(t, f.check(), RuleOrphanID, "ALPHA-070", "retired")
	})

	t.Run("TOOL-044 text that is not a known prefix is ignored", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/more_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Log(\"UTF-800 and ZED-123 are not scenario IDs\")\n}\n")
		requireNoRule(t, f.check(), RuleOrphanID)
	})

	t.Run("TOOL-044 a prefix inside a longer word is not an ID", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/more_test.go", "package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Log(\"XALPHA-123 is not ALPHA-123\")\n}\n")
		res := f.check()
		requireProblem(t, res, RuleOrphanID, "ALPHA-123")
		for _, p := range res.Problems {
			assert.NotEqual(t, "XALPHA-123", p.Row)
		}
	})

	t.Run("TOOL-044 files under testdata and hidden directories are skipped", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		body := "package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Log(\"ALPHA-997\")\n}\n"
		f.writeFile("src/internal/alpha/testdata/x_test.go", body)
		f.writeFile("src/.hidden/x_test.go", body)
		requireNoRule(t, f.check(), RuleOrphanID)
	})

	t.Run("TOOL-044 every orphan ID is reported once per location", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("src/internal/alpha/more_test.go", fmt.Sprintf("package alpha\n\nimport \"testing\"\n\nfunc TestMore(t *testing.T) {\n\tt.Log(%q)\n\tt.Logf(%q)\n}\n", "ALPHA-996 first", "ALPHA-996 second"))
		count := 0
		for _, p := range f.check().Problems {
			if p.Rule == RuleOrphanID {
				count++
			}
		}
		assert.Equal(t, 2, count)
	})
}
