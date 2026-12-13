package depguardcheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExemptPaths(t *testing.T) {
	t.Parallel()

	const forbidden = "strait/internal/triggers"

	t.Run("TOOL-035 the exempt directories are exactly these", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, []string{
			"internal/crash",
			"internal/e2e",
			"internal/loadtest",
			"internal/api/grpc/proto",
		}, ExemptDirs())
	})

	t.Run("TOOL-035 the suites and test files may import anything", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{
			"internal/runs/doc.go": goSource("internal/runs/doc.go"),
			// An external test package, so the import does not join the package.
			"internal/runs/a_test.go": "package runs_test\n\nimport _ \"strait/internal/triggers\"\n",
		}
		for _, dir := range []string{"internal/crash", "internal/e2e", "internal/loadtest"} {
			files[dir+"/a.go"] = goSource(dir+"/a.go", forbidden, "github.com/jackc/pgx/v5")
		}
		assert.Empty(t, checkTree(t, files))
		out, clean := lint(t, writeTree(t, files), "depguard")
		assert.True(t, clean, out)
	})

	t.Run("TOOL-035 a directory with a similar name is not exempt", func(t *testing.T) {
		t.Parallel()

		assert.False(t, Exempt("internal/crashpoint/crashpoint.go"))
		assert.False(t, Exempt("internal/runs/e2e.go"))
	})

	t.Run("TOOL-036 generated protocol code is outside the rules", func(t *testing.T) {
		t.Parallel()

		generated := "internal/api/grpc/proto/workerv1/worker.pb.go"
		files := map[string]string{generated: goSource(generated, forbidden, "github.com/jackc/pgx/v5")}
		assert.Empty(t, checkTree(t, files))
		out, clean := lint(t, writeTree(t, files), "depguard")
		assert.True(t, clean, out)
	})

	t.Run("TOOL-036 hand-written code beside the generated code still fails", func(t *testing.T) {
		t.Parallel()

		beside := "internal/api/grpc/registry.go"
		generated := "internal/api/grpc/proto/workerv1/worker.pb.go"
		files := map[string]string{
			beside:    goSource(beside, forbidden, "strait/internal/api/grpc/proto/workerv1"),
			generated: goSource(generated),
		}
		findings := checkTree(t, files)
		requireFinding(t, findings, beside, "api-grpc", forbidden)
		assert.Len(t, findings, 1)

		out, clean := lint(t, writeTree(t, files), "depguard")
		require.False(t, clean, out)
		requireLintFinding(t, out, beside, "api-grpc", forbidden)
	})
}
