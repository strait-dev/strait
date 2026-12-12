package main

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"text/template"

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

// No workflow publishes the runtime base images: nothing in the repository or
// the docs pulls them, and an image nobody uses is one more to scan and sign.
func TestNoWorkflowPublishesTheRuntimeImages(t *testing.T) {
	t.Parallel()
	t.Run("TOOL-187 no workflow builds apps/strait/build/runtimes", func(t *testing.T) {
		t.Parallel()
		for name, workflow := range workflows(t) {
			assert.NotContains(t, workflow, "build/runtimes", name)
			assert.NotContains(t, workflow, "runtime-v", name)
		}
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

func TestTheSBOMDiffReadsTheSBOMOfOnePlatform(t *testing.T) {
	t.Parallel()
	script := stepScript(t, "publish-images.yml", "sbom-diff", "Fetch SBOMs and diff")
	format := regexp.MustCompile(`--format '([^']+)'`).FindStringSubmatch(script)
	require.NotNil(t, format, "the SBOM is read with a --format template")

	// buildx answers a multi-platform image with one SBOM per platform.
	spdx := map[string]any{"spdxVersion": "SPDX-2.3", "name": "strait"}
	inspected := map[string]any{"SBOM": map[string]any{
		"linux/amd64": map[string]any{"SPDX": spdx},
		"linux/arm64": map[string]any{"SPDX": map[string]any{"spdxVersion": "SPDX-2.3", "name": "other"}},
	}}
	render := func(text string) string {
		t.Helper()
		tmpl, err := template.New("format").Funcs(template.FuncMap{"json": func(v any) (string, error) {
			data, err := json.Marshal(v)
			return string(data), err
		}}).Parse(text)
		require.NoError(t, err)
		var out strings.Builder
		require.NoError(t, tmpl.Execute(&out, inspected))
		return out.String()
	}

	t.Run("TOOL-186 the template returns the amd64 SBOM of a multi-platform image", func(t *testing.T) {
		t.Parallel()
		want, err := json.Marshal(spdx)
		require.NoError(t, err)
		assert.JSONEq(t, string(want), render(format[1]))
	})
	t.Run("TOOL-186 the template without a platform returns null, which skips the diff", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "null", render(`{{ json .SBOM.SPDX }}`))
	})
	t.Run("TOOL-186 every image the diff reads is built for that platform", func(t *testing.T) {
		t.Parallel()
		workflow := repoFile(t, ".github/workflows/publish-images.yml")
		platforms := regexp.MustCompile(`(?m)^ +platforms: (.+)$`).FindAllStringSubmatch(workflow, -1)
		require.Len(t, platforms, 2, "the API and dashboard images")
		for _, p := range platforms {
			assert.Contains(t, strings.Split(p[1], ","), "linux/amd64")
		}
		assert.Contains(t, script, "for image in strait strait-app; do")
	})
}
