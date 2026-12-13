package workers

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The committed protocol code is what buf generates from the .proto files. CI
// runs the same comparison in the static job, where buf is not on the path.
func TestGeneratedProtocolCodeIsCurrent(t *testing.T) {
	t.Parallel()

	bufPath, err := exec.LookPath("buf")
	if err != nil {
		t.Skip("buf is not installed; the static job compares the generated code")
	}
	out := t.TempDir()
	cmd := exec.CommandContext(t.Context(), bufPath, "generate", "-o", out)
	cmd.Dir = "../.."
	log, err := cmd.CombinedOutput()
	require.NoError(t, err, "buf generate output: %s", log)

	const dir = "proto/workerv1"
	committed, err := filepath.Glob(filepath.Join(dir, "*.pb.go"))
	require.NoError(t, err)
	generated, err := filepath.Glob(filepath.Join(out, "internal", "workers", dir, "*.pb.go"))
	require.NoError(t, err)
	require.NotEmpty(t, generated)
	assert.Len(t, committed, len(generated))
	for _, path := range generated {
		want, err := os.ReadFile(path)
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(dir, filepath.Base(path)))
		require.NoError(t, err)
		assert.Equal(t, string(want), string(got), "%s is stale; run make proto", filepath.Base(path))
	}
}
