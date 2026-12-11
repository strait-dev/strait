package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
}
