package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A suite job restores a build cache that only the cache job of ci.yml writes,
// so it compiles from nothing whatever that job did not build.

// cacheArms is the shell the cache job runs for each flavor.
func cacheArms(t *testing.T) map[string]string {
	t.Helper()
	job := jobBlocks(t, repoFile(t, ".github/workflows/ci.yml"))["cache"]
	_, body, found := strings.Cut(job, `case "$FLAVOR" in`)
	require.True(t, found, "the cache job picks its build by flavor")
	body, _, found = strings.Cut(body, "esac")
	require.True(t, found)
	arms := make(map[string]string)
	for _, arm := range strings.Split(body, ";;") {
		name, commands, found := strings.Cut(strings.TrimSpace(arm), ")")
		if found {
			// The last line of an arm ends like the others.
			arms[name] = commands + "\n"
		}
	}
	matrix := regexp.MustCompile(`flavor: \[([^\]]+)\]`).FindStringSubmatch(job)
	require.NotNil(t, matrix)
	flavors := strings.Split(matrix[1], ", ")
	require.Len(t, flavors, cacheFlavors)
	for _, flavor := range flavors {
		require.Contains(t, arms, flavor, "a flavor the cache job does not build")
	}
	return arms
}

func TestTheCacheJobBuildsWhatTheJobsBuild(t *testing.T) {
	t.Parallel()
	arms := cacheArms(t)

	t.Run("TOOL-143 every cache a job restores is one the cache job writes", func(t *testing.T) {
		t.Parallel()
		literal := regexp.MustCompile(`(?m)^\s+cache: (\w+)$`)
		for name, workflow := range workflows(t) {
			for _, m := range literal.FindAllStringSubmatch(workflow, -1) {
				if m[1] != "none" && m[1] != "false" {
					assert.Contains(t, arms, m[1], name)
				}
			}
		}
	})

	t.Run("TOOL-143 the fuzz jobs restore the instrumented build", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, repoFile(t, ".github/workflows/fuzz.yml"), "cache: fuzz\n")
		assert.Contains(t, arms["fuzz"], "FUZZ_BUILD_ONLY=1")
		assert.Contains(t, arms["fuzz"], ".github/scripts/fuzz.sh")
	})

	t.Run("TOOL-143 building the fuzz cache compiles every package and fuzzes nothing", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		calls := filepath.Join(dir, "calls")
		stub(t, dir, "go", `echo "$*" >>"`+calls+`"`)
		out, err := runScript(t, dir, []string{
			"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"FUZZ_BUILD_ONLY=1",
			`TARGETS=[{"package":"./a","name":"FuzzOne","tags":"-"},{"package":"./a","name":"FuzzTwo","tags":"-"},` +
				`{"package":"./b","name":"FuzzThree","tags":"integration"}]`,
		}, ".github/scripts/fuzz.sh")
		require.NoError(t, err, out)
		data, err := os.ReadFile(calls)
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		slices.Sort(lines)
		assert.Equal(t, []string{
			"test -run ^$ -fuzz ^$ ./a",
			"test -tags integration -run ^$ -fuzz ^$ ./b",
		}, lines)
	})

	t.Run("TOOL-143 the race cache holds the unit build and the integration race build", func(t *testing.T) {
		t.Parallel()
		test := jobBlocks(t, repoFile(t, ".github/workflows/test.yml"))
		require.Contains(t, test["unit"], "go test -json -race -cover ")
		require.Contains(t, test["integration"], "-tags=integration")
		require.Contains(t, test["integration"], "args+=(-race)")
		assert.Contains(t, arms["race"], "go test -race -cover -exec true ./...\n")
		assert.Contains(t, arms["race"], "go test -race -tags=integration -exec true ./...\n")
	})

	t.Run("TOOL-143 the default cache builds and vets every tag set of the build and vet job", func(t *testing.T) {
		t.Parallel()
		sets := regexp.MustCompile(`for tags in (.+); do`).FindStringSubmatch(repoFile(t, ".github/workflows/lint.yml"))
		require.NotNil(t, sets)
		tags := strings.Fields(sets[1])
		require.Len(t, tags, 4)
		for _, set := range tags {
			flag := ""
			if set = strings.Trim(set, `"`); set != "" {
				flag = " -tags=" + set
			}
			assert.Contains(t, arms["default"], "go build"+flag+" ./...\n")
		}
		for _, set := range tags {
			// go vet reads the same files under the same tags in either order.
			if set = strings.Trim(set, `"`); set != "" {
				names := strings.Split(set, ",")
				slices.Reverse(names)
				assert.Regexp(t, `go vet -tags=(`+regexp.QuoteMeta(set)+`|`+regexp.QuoteMeta(strings.Join(names, ","))+`) \./\.\.\.`, arms["default"])
			}
		}
	})

	t.Run("TOOL-143 the crash cache holds the clock binary build", func(t *testing.T) {
		t.Parallel()
		const hook = "STRAIT_CRASH_PREBUILD"
		assert.Contains(t, arms["crash"], hook+"=1 go test -tags=crash -count=1 ./internal/crash/\n")
		main := repoFile(t, "apps/strait/internal/crash/main_test.go")
		assert.Contains(t, main, `"`+hook+`"`)
		assert.Contains(t, main, "buildClockBinary(")
	})
}

func TestTheGateNeedsNoCache(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-144 ci-gate restores no module or build cache", func(t *testing.T) {
		t.Parallel()
		gate := jobBlocks(t, repoFile(t, ".github/workflows/ci.yml"))[gateCheck]
		assert.Contains(t, gate, "cache: none\n          modules: \"false\"\n")
		assert.Contains(t, repoFile(t, ".github/actions/setup-go/action.yml"), "if: ${{ inputs.modules == 'true' }}")
	})

	t.Run("TOOL-144 ciplan imports nothing the module cache would hold", func(t *testing.T) {
		t.Parallel()
		out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", ".").Output()
		require.NoError(t, err)
		assert.Equal(t, []string{"strait/cmd/ciplan"}, strings.Fields(string(out)))
	})
}
