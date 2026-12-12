package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// The contributing pages say what CI does, so the parts of them that are lists
// are held to the workflows.
func TestTheContributingPagesMatchTheWorkflows(t *testing.T) {
	t.Parallel()
	ci := repoFile(t, "apps/strait/docs/contributing/ci.md")

	t.Run("TOOL-175 the testing page names every shard with its own kill count", func(t *testing.T) {
		t.Parallel()
		var shards []struct {
			Name  string `json:"name"`
			Kills string `json:"kills"`
		}
		require.NoError(t, json.Unmarshal([]byte(repoFile(t, ".github/crash-shards.json")), &shards))
		page := repoFile(t, "apps/strait/docs/testing.md")
		_, rest, found := strings.Cut(page, "A shard with `kills` in")
		require.True(t, found)
		line, _, found := strings.Cut(rest, "\n\n")
		require.True(t, found)
		own := 0
		for _, shard := range shards {
			if shard.Kills == "" {
				continue
			}
			own++
			assert.Contains(t, line, fmt.Sprintf("%#q %s", shard.Name, shard.Kills))
		}
		assert.Positive(t, own)
	})

	t.Run("TOOL-176 the CI page names every workflow that starts by itself outside ci.yml", func(t *testing.T) {
		t.Parallel()
		started := regexp.MustCompile(`(?m)^ {2}(push|pull_request):`)
		named := regexp.MustCompile(`(?m)^name: (.+)$`)
		var outside []string
		for file, workflow := range workflows(t) {
			if file != "ci.yml" && started.MatchString(workflow) {
				name := named.FindStringSubmatch(workflow)
				require.NotNil(t, name, file)
				outside = append(outside, name[1])
			}
		}
		counts := []string{"No", "One", "Two", "Three", "Four", "Five", "Six", "Seven"}
		require.Less(t, len(outside), len(counts))
		assert.Contains(t, ci, counts[len(outside)]+" workflows start by themselves")
		for _, name := range outside {
			assert.Contains(t, ci, "`"+name+"`")
		}
	})

	t.Run("TOOL-188 the testing page names every run that starts the load workflow", func(t *testing.T) {
		t.Parallel()
		_, row, found := strings.Cut(repoFile(t, "apps/strait/docs/testing.md"), "\n| `loadtest.yml` |")
		require.True(t, found)
		row, _, _ = strings.Cut(row, "\n")
		for _, label := range []string{"ci:load", "ci:full"} {
			assert.True(t, choose(pullRequest(t, "feature", false, label), nil, true, false).Run["load"], label)
			assert.Contains(t, row, "`"+label+"`")
		}
		assert.True(t, choose(pullRequest(t, "release-please--branches--master", false), nil, true, false).Run["load"])
		assert.Contains(t, row, "the release pull request")
	})

	t.Run("TOOL-188 the CI page names the static steps that do not run at once", func(t *testing.T) {
		t.Parallel()
		var workflow struct {
			Jobs map[string]struct {
				Steps []struct {
					Name string `yaml:"name"`
					If   string `yaml:"if"`
				} `yaml:"steps"`
			} `yaml:"jobs"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(repoFile(t, ".github/workflows/static.yml")), &workflow))
		// A check of its own runs after the parallel ones, failed or not.
		words := map[string]string{
			"Conventional Commits":                "commitlint",
			"zizmor":                              "zizmor",
			"Report expired .trivyignore entries": "the `.trivyignore` report",
		}
		var own []string
		for _, step := range workflow.Jobs["static"].Steps {
			if strings.Contains(step.If, "!cancelled()") {
				own = append(own, step.Name)
			}
		}
		assert.ElementsMatch(t, slices.Collect(maps.Keys(words)), own)
		assert.Contains(t, ci, "all those of `static checks` but three")
		for _, word := range words {
			assert.Contains(t, ci, word)
		}
		assert.Contains(t, ci, "the repository scan, which runs on every pull request and push")
	})
}
