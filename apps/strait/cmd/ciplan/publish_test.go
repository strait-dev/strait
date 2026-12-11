package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// stepScript is the run block of the named step of a workflow job.
func stepScript(t *testing.T, workflow, job, step string) string {
	t.Helper()
	var parsed struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string `yaml:"name"`
				Run  string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(repoFile(t, ".github/workflows/"+workflow)), &parsed))
	for _, s := range parsed.Jobs[job].Steps {
		if s.Name == step {
			return s.Run
		}
	}
	require.FailNow(t, "no such step", "%s %s %s", workflow, job, step)
	return ""
}

func TestRuntimeImagesPublishOnlyFromTheirTag(t *testing.T) {
	t.Parallel()
	script := stepScript(t, "publish-runtimes.yml", "resolve-tag", "Determine tag")

	for name, tc := range map[string]struct{ ref, want string }{
		"a runtime release tag":    {"refs/tags/runtime-v1.2.3", "value=1.2.3\npush=true\n"},
		"a run by hand on master":  {"refs/heads/master", "value=dev-abc\npush=false\n"},
		"a run by hand on a topic": {"refs/heads/runtime-v9", "value=dev-abc\npush=false\n"},
		"a product release tag":    {"refs/tags/v1.2.3", "value=dev-abc\npush=false\n"},
	} {
		t.Run("TOOL-171 "+name, func(t *testing.T) {
			t.Parallel()
			output := filepath.Join(t.TempDir(), "output")
			cmd := exec.CommandContext(t.Context(), "bash", "-c", script)
			cmd.Env = append(os.Environ(), "REF="+tc.ref, "SHA=abc", "GITHUB_OUTPUT="+output)
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, string(out))
			data, err := os.ReadFile(output)
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(data))
		})
	}

	t.Run("TOOL-171 the build pushes and moves latest only when that step says so", func(t *testing.T) {
		t.Parallel()
		build := jobBlocks(t, repoFile(t, ".github/workflows/publish-runtimes.yml"))["build"]
		assert.Contains(t, build, "push: ${{ needs.resolve-tag.outputs.push == 'true' }}\n")
		assert.Contains(t, build, "${{ needs.resolve-tag.outputs.push == 'true' && format('{0}/{1}/runtime-{2}:latest', ")
	})
}
