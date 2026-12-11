package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

// A tag is what users pull, so none may point at an image that was not scanned
// and signed, and a release is built from the tagged files alone.
func TestReleaseImagesAreTaggedAfterTheyAreChecked(t *testing.T) {
	t.Parallel()
	jobs := jobBlocks(t, repoFile(t, ".github/workflows/publish-images.yml"))

	for _, job := range []string{"api", "strait-app"} {
		t.Run("TOOL-172 the "+job+" job", func(t *testing.T) {
			t.Parallel()
			text := jobs[job]
			assert.Contains(t, text, "push-by-digest=true,name-canonical=true,push=true\n")
			assert.NotContains(t, text, "\n          tags: ${{ steps.meta.outputs.tags }}", "the build tags nothing")
			assert.NotContains(t, text, "type=gha", "no cache is read or written")
			assert.Contains(t, text, "no-cache: true\n")
			at := func(part string) int {
				i := strings.Index(text, part)
				require.GreaterOrEqual(t, i, 0, part)
				return i
			}
			tag := at("docker buildx imagetools create")
			assert.Greater(t, tag, at("Scan pushed image with Trivy (amd64)"))
			assert.Greater(t, tag, at("Scan pushed image with Trivy (arm64)"))
			assert.Greater(t, tag, at("cosign verify"))
			assert.Equal(t, 1, strings.Count(text, "imagetools create"))
			assert.Contains(t, text, `if [[ "$got" != "$DIGEST" ]]; then`)
		})
	}
}
