package coveragecheck

import (
	"path/filepath"
	"testing"
)

func TestProofByOtherTests(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-043 a covered row may cite a test of another repository", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.spec("beta").Rows[0].Test = "`strait-dev/strait-ts: test/serve/bun.test.ts:30` (sdk)"
		f.write()
		requireNoRule(t, f.check(), RuleProof)
		requireNoRule(t, f.check(), RuleProofID)
	})

	t.Run("TOOL-043 a covered row may cite a TypeScript test of this repository", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		// The module sits two folders below the repository root, as apps/strait does.
		f.src = filepath.Join(f.root, "repo", "apps", "strait")
		f.writeFile("repo/apps/strait/internal/alpha/alpha_test.go", alphaGo)
		f.writeFile("repo/apps/app/live.test.ts", "test('a', () => {})\n")

		row := &f.spec("beta").Rows[0]
		row.Test = "apps/app/live.test.ts:1 (unit)"
		f.write()
		requireNoRule(t, f.check(), RuleProof)

		row.Test = "apps/app/live.test.ts:2 (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "live.test.ts:2 is after the end of the file")

		row.Test = "apps/app/live.test.ts (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "without a line number")

		row.Test = "apps/app/gone.test.ts:1 (unit)"
		f.write()
		requireProblem(t, f.check(), RuleProof, "BETA-001", "gone.test.ts", "does not exist in the repository")
	})
}
