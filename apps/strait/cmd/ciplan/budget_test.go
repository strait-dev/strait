package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

type workflowYAML struct {
	Jobs map[string]struct {
		If       string         `yaml:"if"`
		Uses     string         `yaml:"uses"`
		With     map[string]any `yaml:"with"`
		Strategy struct {
			Matrix map[string]any `yaml:"matrix"`
		} `yaml:"strategy"`
	} `yaml:"jobs"`
}

func loadWorkflow(t *testing.T, name string) workflowYAML {
	t.Helper()
	var w workflowYAML
	require.NoError(t, yaml.Unmarshal([]byte(repoFile(t, ".github/workflows/"+name)), &w))
	require.NotEmpty(t, w.Jobs, name)
	return w
}

var (
	inputRef = regexp.MustCompile(`^\$\{\{ fromJSON\(inputs\.(\w+)\) \}\}$`)
	planRef  = regexp.MustCompile(`fromJSON\(needs\.plan\.outputs\.plan\)\.([\w.]+)`)
	modeIf   = regexp.MustCompile(`^\$\{\{ inputs\.mode == '(\w+)' \}\}$`)
	// flagIf is a job that runs when the caller or the person sets an input.
	flagIf = regexp.MustCompile(`^\$\{\{ inputs\.(\w+) \}\}$`)
)

// matrixLegs is how many jobs a matrix starts. A matrix written from an input is
// followed to the field of the plan the caller passes.
func matrixLegs(t *testing.T, matrix, with, plan map[string]any) int {
	t.Helper()
	if len(matrix) == 0 {
		return 1
	}
	if include, ok := matrix["include"]; ok {
		require.Len(t, matrix, 1, "count an include next to other keys by hand")
		list, ok := include.([]any)
		require.True(t, ok)
		return len(list)
	}
	legs := 1
	for key, value := range matrix {
		switch v := value.(type) {
		case []any:
			legs *= len(v)
		case string:
			input := inputRef.FindStringSubmatch(v)
			require.NotNil(t, input, "matrix %s: cannot count %q", key, v)
			expression, ok := with[input[1]].(string)
			require.True(t, ok, "matrix %s: the caller passes no %s", key, input[1])
			path := planRef.FindStringSubmatch(expression)
			require.NotNil(t, path, "matrix %s: cannot count %q", key, expression)
			var field any = plan
			for part := range strings.SplitSeq(path[1], ".") {
				object, ok := field.(map[string]any)
				require.True(t, ok, path[1])
				field = object[part]
			}
			list, ok := field.([]any)
			require.True(t, ok, "%s of the plan is not a list", path[1])
			legs *= len(list)
		default:
			require.Failf(t, "cannot count a matrix", "%s: %v", key, v)
		}
	}
	return legs
}

// startedJobs counts, from the workflow files, the jobs a run of a plan starts.
// It fails on anything it cannot count, so a new construct is never ignored.
func startedJobs(t *testing.T, plan map[string]any) int {
	t.Helper()
	runs, ok := plan["run"].(map[string]any)
	require.True(t, ok)
	ci := loadWorkflow(t, "ci.yml")
	total := 0
	for name, job := range ci.Jobs {
		planned, _ := runs[name].(bool)
		if name != planJob && name != gateCheck && !planned {
			continue
		}
		if job.Uses == "" {
			total += matrixLegs(t, job.Strategy.Matrix, nil, plan)
			continue
		}
		file := strings.TrimPrefix(job.Uses, "$/.github/workflows/")
		for inner, called := range loadWorkflow(t, file).Jobs {
			require.Empty(t, called.Uses, "%s: count a nested workflow here", file)
			if called.If != "" {
				mode, set := modeIf.FindStringSubmatch(called.If), flagIf.FindStringSubmatch(called.If)
				require.True(t, mode != nil || set != nil, "%s job %s: cannot evaluate %q", file, inner, called.If)
				if len(mode) > 0 && job.With["mode"] != mode[1] {
					continue
				}
				if len(set) > 0 {
					// An input the caller does not pass is empty.
					if on, ok := job.With[set[1]].(bool); !ok || !on {
						continue
					}
				}
			}
			total += matrixLegs(t, called.Strategy.Matrix, job.With, plan)
		}
	}
	return total
}

// integrationShards writes a shard file of the size ci.yml asks testtimings for.
func integrationShards(t *testing.T, name string) string {
	t.Helper()
	asked := regexp.MustCompile(`-shards (\d+) -parallel \d+ \\\n\s+"\$\{packages\[@\]\}" >"\$RUNNER_TEMP/` + name + `\.json"`).
		FindStringSubmatch(repoFile(t, ".github/workflows/ci.yml"))
	require.NotNil(t, asked, "ci.yml must plan %s with a shard count", name)
	count, err := strconv.Atoi(asked[1])
	require.NoError(t, err)
	shards := make([]string, count)
	for i := range shards {
		shards[i] = fmt.Sprintf(`{"name":"group-%d","packages":["p"]}`, i+1)
	}
	file := filepath.Join(t.TempDir(), name+".json")
	require.NoError(t, os.WriteFile(file, []byte("["+strings.Join(shards, ",")+"]"), 0o600))
	return file
}

// planFor runs the plan command as ci.yml does.
func planFor(t *testing.T, name, payload string, changed ...string) (plan Plan, raw map[string]any) {
	t.Helper()
	dir := t.TempDir()
	event := filepath.Join(dir, "event.json")
	require.NoError(t, os.WriteFile(event, []byte(payload), 0o600))
	args := []string{
		"plan", "-dir", "../..", "-event", name, "-payload", event,
		"-integration", integrationShards(t, "integration"),
		"-integration-race", integrationShards(t, "integration-race"),
		// A head that holds its base.
		"-merge-tree", "same", "-head-tree", "same",
	}
	if len(changed) > 0 {
		list := filepath.Join(dir, "changed.txt")
		require.NoError(t, os.WriteFile(list, []byte(strings.Join(changed, "\x00")+"\x00"), 0o600))
		args = append(args, "-changed", list)
	}
	var out bytes.Buffer
	require.NoError(t, run(t.Context(), args, &out))
	require.NoError(t, json.Unmarshal(out.Bytes(), &plan))
	require.NoError(t, json.Unmarshal(out.Bytes(), &raw))
	return plan, raw
}

// prPayload is a push to a pull request, or with labels the event that added the first of them.
func prPayload(head string, labels ...string) string {
	named := make([]string, len(labels))
	for i, l := range labels {
		named[i] = fmt.Sprintf(`{"name":%q}`, l)
	}
	action := `"action":"synchronize"`
	if len(labels) > 0 {
		action = `"action":"labeled","label":` + named[0]
	}
	return fmt.Sprintf(`{%s,"repository":{"full_name":"o/r"},"pull_request":{"labels":[%s],"head":{"ref":%q,"repo":{"full_name":"o/r"}}}}`,
		action, strings.Join(named, ","), head)
}

func TestARunStaysWithinItsJobBudget(t *testing.T) {
	t.Parallel()
	// A change that reaches every fast check: the most a pull request starts
	// without asking for a suite.
	everything := []string{"apps/strait/go.mod", "apps/app/a.ts", ".github/workflows/ci.yml"}
	pushed := strings.Replace(prPayload("feature", "ci:full"), `"action":"labeled"`, `"action":"synchronize"`, 1)
	// ciplan fails if this count drifts from what the files start, so a new job
	// is a deliberate change of these numbers.
	tests := map[string]struct {
		event, payload string
		jobs, limit    int
	}{
		"a pull request that changes CI":   {"pull_request", prPayload("feature"), 7, 7},
		"a push to a labeled pull request": {"pull_request", pushed, 7, 7},
		"the release pull request":         {"pull_request", prPayload("release-please--branches--master"), 27, maxJobs},
		"ci:full":                          {"pull_request", prPayload("feature", "ci:full"), 27, maxJobs},
		"ci:test":                          {"pull_request", prPayload("feature", "ci:test"), 7, maxJobs},
		"ci:integration":                   {"pull_request", prPayload("feature", "ci:integration"), 9, maxJobs},
		"ci:e2e":                           {"pull_request", prPayload("feature", "ci:e2e"), 9, maxJobs},
		"ci:crash":                         {"pull_request", prPayload("feature", "ci:crash"), 13, maxJobs},
		"ci:load":                          {"pull_request", prPayload("feature", "ci:load"), 12, maxJobs},
		"ci:specs":                         {"pull_request", prPayload("feature", "ci:specs"), 8, maxJobs},
		"every label at once": {
			"pull_request",
			prPayload("feature", "ci:test", "ci:integration", "ci:e2e", "ci:crash", "ci:load", "ci:specs", "ci:full"),
			27, maxJobs,
		},
		"a push":                     {"push", `{}`, 9, maxJobs},
		"a manual run of everything": {"workflow_dispatch", `{"inputs":{"suite":"full"}}`, 27, maxJobs},
	}
	for name, tc := range tests {
		t.Run("TOOL-091 "+name, func(t *testing.T) {
			t.Parallel()
			var changed []string
			if tc.event == "pull_request" {
				changed = everything
			}
			plan, raw := planFor(t, tc.event, tc.payload, changed...)
			names, err := plan.runners()
			require.NoError(t, err)
			assert.Len(t, names, startedJobs(t, raw), "the planner and the workflows disagree: %v", names)
			assert.Len(t, names, tc.jobs, "%v", names)
			assert.LessOrEqual(t, len(names), tc.limit, "%v", names)
		})
	}

	t.Run("TOOL-091 a plan over the budget is refused", func(t *testing.T) {
		t.Parallel()
		shards := strings.Repeat(`{"name":"x"},`, maxJobs) + `{"name":"x"}`
		plan := Plan{Run: map[string]bool{"integration": true}, Integration: json.RawMessage("[" + shards + "]")}
		require.ErrorContains(t, plan.withinBudget(), "more than 30")
	})
	t.Run("TOOL-091 a job nobody counts is refused", func(t *testing.T) {
		t.Parallel()
		require.ErrorContains(t, Plan{Run: map[string]bool{"surprise": true}}.withinBudget(), "no job count")
	})
	t.Run("TOOL-091 the browser tests are split by the size of their matrix", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, repoFile(t, ".github/workflows/e2e.yml"), fmt.Sprintf("--shard=${{ matrix.shard }}/%d", e2eShards))
	})
}
