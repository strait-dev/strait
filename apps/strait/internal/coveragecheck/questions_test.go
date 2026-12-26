package coveragecheck

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQuestions(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-048 a question defined in the file passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[0].Expected = "ok after ALPHA-Q1 is decided"
		f.write()
		requireNoRule(t, f.check(), RuleQuestion)
	})

	t.Run("TOOL-048 a question defined in another matrix passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Expected = "ok after ALPHA-Q1 is decided"
		f.write()
		requireNoRule(t, f.check(), RuleQuestion)
	})

	t.Run("TOOL-048 a question that only open-questions.md defines passes", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("v2/open-questions.md", "| BETA-Q5 | defined only here |\n")
		f.spec("beta").Rows[0].Expected = "ok after BETA-Q5"
		f.write()
		requireNoRule(t, f.check(), RuleQuestion)
	})

	t.Run("TOOL-048 a dangling question number fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[0].Expected = "ok after ALPHA-Q9"
		f.write()
		requireProblem(t, f.check(), RuleQuestion, "alpha.md", "ALPHA-001", "ALPHA-Q9")
	})

	t.Run("TOOL-048 a dangling number in the Status note fails", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[2].Note = "new, ALPHA-Q7"
		f.write()
		requireProblem(t, f.check(), RuleQuestion, "ALPHA-003", "ALPHA-Q7")
	})

	t.Run("TOOL-048 a question id with a letter suffix and a nested prefix is read", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("alpha").Rows[0].Expected = "see ALPHA-QT2, then DB-TOOL-Q6"
		f.write()
		res := f.check()
		requireProblem(t, res, RuleQuestion, "DB-TOOL-Q6")
		for _, p := range res.Problems {
			require.NotContains(t, p.String(), "ALPHA-QT2, which is not", "ALPHA-QT2 is defined")
		}
	})

	t.Run("TOOL-048 a missing open-questions.md leaves only the matrices as the source", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		require.NoError(t, os.Remove(filepath.Join(f.root, "v2", "open-questions.md")))
		f.spec("alpha").Rows[0].Expected = "ok after ALPHA-Q1"
		f.spec("alpha").Rows[1].Expected = "ok after BETA-Q4"
		f.write()
		res := f.check()
		requireProblem(t, res, RuleQuestion, "BETA-Q4")
		for _, p := range res.Problems {
			require.NotContains(t, p.String(), "names open question ALPHA-Q1")
		}
	})

	t.Run("TOOL-048 an explicit questions file is used", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.writeFile("elsewhere.md", "BETA-Q8\n")
		f.spec("beta").Rows[0].Expected = "ok after BETA-Q8"
		f.write()
		res := Check(Options{CoverageDir: f.coverage, SrcDir: f.src, QuestionsFile: filepath.Join(f.root, "elsewhere.md")})
		requireNoRule(t, res, RuleQuestion)
	})
}
