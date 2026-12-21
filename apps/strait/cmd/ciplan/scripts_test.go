package main

import (
	"fmt"
	"go/build/constraint"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

// A job that folds several checks or shards is only as good as the shell that
// runs them, so these tests run the scripts.

func stub(t *testing.T, dir, name, script string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/usr/bin/env bash\n"+script), 0o700))
}

func runScript(t *testing.T, dir string, env []string, script string, args ...string) (string, error) {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", "..", "..", "..", script))
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), "bash", append([]string{abs}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestChecksThatShareAJobAllReport(t *testing.T) {
	t.Parallel()
	const script = ".github/scripts/parallel.sh"

	t.Run("TOOL-092 a failing check fails the job after the others ran", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		out, err := runScript(t, dir, nil, script, "first=false", "second=sleep 1; touch second", "third=touch third")
		require.Error(t, err)
		assert.FileExists(t, filepath.Join(dir, "second"))
		assert.FileExists(t, filepath.Join(dir, "third"))
		assert.Contains(t, out, "::group::first: FAILED")
		assert.Contains(t, out, "::group::third: ok")
		assert.Contains(t, out, "::error::failed: first")
	})
	t.Run("TOOL-092 a check stops at its first failing command", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		_, err := runScript(t, dir, nil, script, "lines=false\ntouch after", "pipe=false | true")
		require.Error(t, err)
		assert.NoFileExists(t, filepath.Join(dir, "after"))
	})
	t.Run("TOOL-092 checks that pass end the job well", func(t *testing.T) {
		t.Parallel()
		out, err := runScript(t, t.TempDir(), nil, script, "one=echo a=b", "two=true")
		require.NoError(t, err, out)
		assert.Contains(t, out, "a=b")
	})
	t.Run("TOOL-092 nothing to run is an error, not a pass", func(t *testing.T) {
		t.Parallel()
		for _, args := range [][]string{nil, {"true"}, {"name="}} {
			_, err := runScript(t, t.TempDir(), nil, script, args...)
			require.Error(t, err, "%q", args)
		}
	})
}

func TestTheReleasePullRequestFollowsMaster(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("the release script needs jq, which a CI runner has")
	}
	release := func(t *testing.T, pulls, fail string) ([]string, error) {
		t.Helper()
		dir := t.TempDir()
		calls := filepath.Join(dir, "calls")
		stub(t, dir, "gh", `if [[ "$2" == list ]]; then
  cat <<'JSON'
`+pulls+`
JSON
  exit
fi
echo "$*" >>"`+calls+`"
[[ "$2" != "`+fail+`" ]]`)
		out, err := runScript(t, dir, []string{
			"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"), "REPO=o/r", "BASE=master",
		}, ".github/scripts/release-pr.sh")
		data, readErr := os.ReadFile(calls)
		if readErr != nil {
			t.Log(out)
			return nil, err
		}
		return strings.Split(strings.TrimSpace(string(data)), "\n"), err
	}
	pull := func(number int, head string, draft, fork bool) string {
		return fmt.Sprintf(`{"number":%d,"headRefName":%q,"isDraft":%t,"isCrossRepository":%t}`, number, head, draft, fork)
	}
	const head = "release-please--branches--master"

	t.Run("TOOL-141 a ready release pull request is drafted before its branch is updated", func(t *testing.T) {
		t.Parallel()
		calls, err := release(t, "["+pull(7, head, false, false)+"]", "")
		require.NoError(t, err)
		assert.Equal(t, []string{"pr ready 7 --repo o/r --undo", "pr update-branch 7 --repo o/r"}, calls)
	})
	t.Run("TOOL-141 a draft is only updated, and no other pull request is touched", func(t *testing.T) {
		t.Parallel()
		calls, err := release(t, "["+strings.Join([]string{
			pull(7, head, true, false), pull(8, "feature", false, false), pull(9, head, false, true),
		}, ",")+"]", "")
		require.NoError(t, err)
		assert.Equal(t, []string{"pr update-branch 7 --repo o/r"}, calls)
	})
	t.Run("TOOL-141 no release pull request is nothing to do", func(t *testing.T) {
		t.Parallel()
		calls, err := release(t, "[]", "")
		require.NoError(t, err)
		assert.Empty(t, calls)
	})
	t.Run("TOOL-141 a branch that cannot be updated fails the job", func(t *testing.T) {
		t.Parallel()
		_, err := release(t, "["+pull(7, head, false, false)+"]", "update-branch")
		require.Error(t, err)
	})
}

func TestTheStaticJobRunsEveryPlannedCheck(t *testing.T) {
	t.Parallel()
	static := repoFile(t, ".github/workflows/static.yml")
	release := choose(pullRequest(t, "release-please--branches--master", false), nil, false, false)
	require.NotEmpty(t, release.Checks)

	var read []string
	for _, pattern := range []string{`\bif want (\w+); then`, `fromJSON\(inputs\.checks\)\.(\w+) \}\}`} {
		for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(static, -1) {
			read = append(read, m[1])
		}
	}
	slices.Sort(read)

	t.Run("TOOL-093 the planner and the job name the same checks", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, checked(release), slices.Compact(read))
	})
}

func TestEveryLoadTestRunsInOneLane(t *testing.T) {
	t.Parallel()
	var workflow struct {
		Jobs struct {
			Vegeta struct {
				Strategy struct {
					Matrix struct {
						Include []struct {
							First  string `yaml:"first"`
							Second string `yaml:"second"`
						} `yaml:"include"`
					} `yaml:"matrix"`
				} `yaml:"strategy"`
			} `yaml:"vegeta"`
		} `yaml:"jobs"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(repoFile(t, ".github/workflows/loadtest.yml")), &workflow))
	var lanes []*regexp.Regexp
	for _, job := range workflow.Jobs.Vegeta.Strategy.Matrix.Include {
		for _, filter := range []string{job.First, job.Second} {
			require.NotEmpty(t, filter)
			lanes = append(lanes, regexp.MustCompile(filter))
		}
	}
	require.Len(t, lanes, 2*vegetaShards)

	files, err := filepath.Glob("../../test/loadtest/*_test.go")
	require.NoError(t, err)
	var tests []string
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		// A test that starts its own P0 stack is a capacity check, not an attack on the shared server.
		if strings.Contains(string(data), "startP0Stack(") {
			continue
		}
		for _, m := range regexp.MustCompile(`(?m)^func (Test\w+)\(`).FindAllStringSubmatch(string(data), -1) {
			tests = append(tests, m[1])
		}
	}
	require.NotEmpty(t, tests)

	t.Run("TOOL-094 every attack test is in exactly one lane", func(t *testing.T) {
		t.Parallel()
		for _, name := range tests {
			// The capacity job runs the P0 measurements; the P3 ones and the gateway load are run by hand.
			if name == "TestMain" || name == "TestGatewayLoad" || strings.HasPrefix(name, "TestP0") || strings.HasPrefix(name, "TestP3") {
				continue
			}
			matched := 0
			for _, lane := range lanes {
				if lane.MatchString(name) {
					matched++
				}
			}
			assert.Equal(t, 1, matched, name)
		}
	})
}

// crashDirs lists the packages of the module with a file whose build constraint
// names the crash tag.
func crashDirs(t *testing.T) []string {
	t.Helper()
	var dirs []string
	require.NoError(t, filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		for line := range strings.Lines(string(data)) {
			if !constraint.IsGoBuild(line) {
				continue
			}
			expr, err := constraint.Parse(line)
			if err != nil {
				return fmt.Errorf("parse %s: %w", path, err)
			}
			// The file differs between the two passes when the tag changes the
			// answer for some setting of the others.
			if slices.Contains(regexp.MustCompile(`\w+`).FindAllString(expr.String(), -1), "crash") {
				rel, err := filepath.Rel("../..", filepath.Dir(path))
				if err != nil {
					return fmt.Errorf("relate %s: %w", path, err)
				}
				dirs = append(dirs, "./"+filepath.ToSlash(rel))
			}
		}
		return nil
	}))
	slices.Sort(dirs)
	return slices.Compact(dirs)
}

func TestTheLintScriptStillReadsTheCrashFiles(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	stub(t, bin, "golangci-lint", `echo "$*" >>"`+calls+`"`)

	out, err := runScript(t, "../..", []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"GOLANGCI_LINT_CACHE=" + t.TempDir(),
		"STRAIT_LINT_PARALLEL=0",
		"STRAIT_LINT_CONCURRENCY=4",
	}, "apps/strait/scripts/lint-go.sh")
	require.NoError(t, err, out)
	data, err := os.ReadFile(calls)
	require.NoError(t, err)

	t.Run("TOOL-095 the whole module, then every package the crash tag changes", func(t *testing.T) {
		t.Parallel()
		dirs := crashDirs(t)
		require.Contains(t, dirs, "./internal/crash")
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		require.Len(t, lines, 4)
		assert.Equal(t, "run --concurrency 4 ./...", lines[0])
		crash, found := strings.CutPrefix(lines[1], "run --concurrency 4 --build-tags=crash ")
		require.True(t, found, lines[1])
		assert.ElementsMatch(t, dirs, strings.Fields(crash))
	})
	t.Run("TOOL-191 the load packages under the loadtest and integration tags", func(t *testing.T) {
		t.Parallel()
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		require.Len(t, lines, 4)
		assert.Equal(t, "run --concurrency 4 --build-tags=loadtest,integration ./internal/loadtest/... ./test/loadtest/...", lines[3])
	})
	t.Run("TOOL-193 the nolint comments of the whole module under the integration tag", func(t *testing.T) {
		t.Parallel()
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		require.Len(t, lines, 4)
		assert.Equal(t, "run --concurrency 4 --build-tags=integration,longtest,planetscale --enable-only=nolintlint ./...", lines[2])
	})
	t.Run("TOOL-193 a pass of the linter reads every Go file, whatever its build tags", func(t *testing.T) {
		t.Parallel()
		unread, err := filesNoPassReads("../..", strings.Split(strings.TrimSpace(string(data)), "\n"))
		require.NoError(t, err)
		assert.Empty(t, unread, "add a pass to lint-go.sh that builds with their tags")
	})
}

// otherSystems are the constraints on the system the linter runs on, which no
// pass can set.
var otherSystems = []string{"darwin", "linux", "unix", "windows"}

// filesNoPassReads lists the Go files under module whose build constraint no
// golangci-lint call in calls meets. A constraint on the operating system alone
// counts as met.
func filesNoPassReads(module string, calls []string) ([]string, error) {
	type pass struct {
		tags     []string
		patterns []string
	}
	passes := make([]pass, 0, len(calls))
	for _, call := range calls {
		var p pass
		for arg := range strings.FieldsSeq(call) {
			if tags, ok := strings.CutPrefix(arg, "--build-tags="); ok {
				p.tags = strings.Split(tags, ",")
			} else if strings.HasPrefix(arg, "./") {
				p.patterns = append(p.patterns, arg)
			}
		}
		passes = append(passes, p)
	}

	var unread []string
	err := filepath.WalkDir(module, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		rel, err := filepath.Rel(module, path)
		if err != nil {
			return fmt.Errorf("relate %s: %w", path, err)
		}
		rel = "./" + filepath.ToSlash(rel)
		dir := rel[:strings.LastIndex(rel, "/")]
		for line := range strings.Lines(string(data)) {
			if !constraint.IsGoBuild(line) {
				continue
			}
			expr, err := constraint.Parse(line)
			if err != nil {
				return fmt.Errorf("parse %s: %w", path, err)
			}
			read := slices.ContainsFunc(passes, func(p pass) bool {
				matches := slices.ContainsFunc(p.patterns, func(pattern string) bool {
					root, deep := strings.CutSuffix(pattern, "/...")
					return dir == root || deep && strings.HasPrefix(dir, root+"/")
				})
				return matches && slices.ContainsFunc([]bool{true, false}, func(system bool) bool {
					return expr.Eval(func(tag string) bool {
						if slices.Contains(otherSystems, tag) {
							return system
						}
						return slices.Contains(p.tags, tag)
					})
				})
			})
			if !read {
				unread = append(unread, rel)
			}
			break
		}
		return nil
	})
	return unread, err
}

func TestAFileNoPassReadsIsFound(t *testing.T) {
	t.Parallel()
	module := t.TempDir()
	for name, line := range map[string]string{
		"a/plain.go":       "",
		"a/integration.go": "//go:build integration",
		"a/notags.go":      "//go:build !integration",
		"a/crash.go":       "//go:build crash && !linux",
		"b/crash.go":       "//go:build crash",
		"b/new.go":         "//go:build soak",
	} {
		path := filepath.Join(module, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(line+"\n\npackage x\n"), 0o600))
	}
	calls := []string{"run ./...", "run --build-tags=crash ./a"}

	t.Run("TOOL-193 a tag no pass sets, and a pass that skips the package, are findings", func(t *testing.T) {
		t.Parallel()
		unread, err := filesNoPassReads(module, calls)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"./a/integration.go", "./b/crash.go", "./b/new.go"}, unread)
	})
	t.Run("TOOL-193 a pass with the tags clears them", func(t *testing.T) {
		t.Parallel()
		unread, err := filesNoPassReads(module, append(calls, "run --build-tags=integration,soak,crash ./..."))
		require.NoError(t, err)
		assert.Empty(t, unread)
	})
}

func TestACrashJobRunsItsShards(t *testing.T) {
	t.Parallel()
	for _, tool := range []string{"jq", "flock"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("the crash job script needs %s, which a CI runner has", tool)
		}
	}
	const shards = `[
		{"name":"short","job":1,"seconds":1,"run":"^TestShort$"},
		{"name":"long","job":1,"seconds":9,"run":"^TestLong$","lease":"60s","kills":"3"},
		{"name":"night","job":1,"seconds":5,"run":"^TestNight$","nightly":true},
		{"name":"other","job":2,"seconds":5,"run":"^TestOther$"}
	]`
	crashJob := func(t *testing.T, fail string, env ...string) (calls []string, out string, err error) {
		t.Helper()
		dir := t.TempDir()
		file := filepath.Join(dir, "shards.json")
		require.NoError(t, os.WriteFile(file, []byte(shards), 0o600))
		log := filepath.Join(dir, "calls")
		stub(t, dir, "go", `[[ " $* " == *" -c "* ]] && exit 0
echo "$* kills=$STRAIT_CRASH_KILLS strict=$STRAIT_CRASH_STRICT lease=${STRAIT_CRASH_LEASE:-}" >>"`+log+`"
[[ "$*" != *"`+fail+`"* ]]`)
		out, err = runScript(t, dir, append([]string{
			"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"SHARDS_FILE=" + file, "JOB=1", "LANES=1", "KILLS=200", "STRICT=true", "GO_TEST_TIMEOUT=25m",
		}, env...), ".github/scripts/crash-job.sh")
		data, readErr := os.ReadFile(log)
		if readErr == nil {
			calls = strings.Split(strings.TrimSpace(string(data)), "\n")
		}
		return calls, out, err
	}
	call := func(run, settings string) string {
		return "test -tags crash -count=1 -v -timeout=25m -run " + run + " -skip ^$ ./internal/crash/... " + settings
	}

	t.Run("TOOL-096 each shard of the job runs with its own settings, longest first", func(t *testing.T) {
		t.Parallel()
		calls, out, err := crashJob(t, "nothing")
		require.NoError(t, err, out)
		assert.Equal(t, []string{
			call("^TestLong$", "kills=3 strict=1 lease=60s"),
			call("^TestShort$", "kills=200 strict=1 lease="),
		}, calls)
	})
	t.Run("TOOL-096 the nightly run adds the nightly shards", func(t *testing.T) {
		t.Parallel()
		calls, out, err := crashJob(t, "nothing", "NIGHTLY=true")
		require.NoError(t, err, out)
		assert.Len(t, calls, 3)
	})
	t.Run("TOOL-096 a failing shard fails the job after the others ran", func(t *testing.T) {
		t.Parallel()
		calls, out, err := crashJob(t, "TestLong")
		require.Error(t, err)
		assert.Len(t, calls, 2)
		assert.Contains(t, out, "::group::long: exit 1")
	})
	t.Run("TOOL-096 a job with no shard is an error, not a pass", func(t *testing.T) {
		t.Parallel()
		calls, _, err := crashJob(t, "nothing", "JOB=9")
		require.Error(t, err)
		assert.Empty(t, calls)
	})
}
