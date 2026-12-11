package docscheck

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/version"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// checkLatestEnv turns on the checks that ask the module proxy for the latest
// releases. They stay off otherwise, so that a release published elsewhere does
// not fail a change that did not cause it.
const checkLatestEnv = "STRAIT_CHECK_LATEST"

// heldBackModules maps a module that is behind on purpose to the reason. An
// entry for a module that is not behind fails, so the list cannot go stale.
var heldBackModules = map[string]string{}

type goMod struct {
	Go      string
	Require []struct {
		Path     string
		Indirect bool
	}
}

type listedModule struct {
	Path     string
	Version  string
	Versions []string
	Update   *struct{ Version string }
	Error    *struct{ Err string }
}

func requireLatestCheck(t *testing.T) {
	t.Helper()
	if os.Getenv(checkLatestEnv) != "1" {
		t.Skipf("needs the module proxy: run `make freshness` (sets %s=1)", checkLatestEnv)
	}
}

func goCommand(t *testing.T, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = filepath.Join("..", "..")
	// Without the usual "direct" fallback, a path the proxy does not have is
	// refused at once instead of being cloned.
	cmd.Env = append(os.Environ(), "GOPROXY=https://proxy.golang.org")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "go %s: %s", strings.Join(args[:2], " "), stderr.String())
	return out
}

func readGoMod(t *testing.T) goMod {
	t.Helper()
	var mod goMod
	require.NoError(t, json.Unmarshal(goCommand(t, "mod", "edit", "-json"), &mod)) //nolint:musttag // the field names are those the go command writes
	require.Regexp(t, `^\d+\.\d+\.\d+$`, mod.Go, "the go line names a patch release")
	return mod
}

func listModules(t *testing.T, args ...string) []listedModule {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(goCommand(t, append([]string{"list", "-m", "-json"}, args...)...)))
	var modules []listedModule
	for {
		var m listedModule
		err := decoder.Decode(&m) //nolint:musttag // the field names are those the go command writes
		if errors.Is(err, io.EOF) {
			return modules
		}
		require.NoError(t, err)
		modules = append(modules, m)
	}
}

func TestTOOL055_GoIsTheLatestRelease(t *testing.T) {
	t.Parallel()

	t.Run("every pin follows go.mod", func(t *testing.T) {
		t.Parallel()
		release := readGoMod(t).Go
		minor := release[:strings.LastIndex(release, ".")]

		for file, want := range map[string]string{
			".github/actions/setup-go/action.yml":          "go-version-file: apps/strait/go.mod",
			".github/workflows/publish-runtimes.yml":       "base_version: \"" + minor + "\"\n            version_arg: GO_VERSION",
			"CONTRIBUTING.md":                              "(https://go.dev/dl/) " + minor + "+",
			"apps/strait/Dockerfile":                       "golang:" + release + "-alpine@sha256:",
			"apps/strait/README.md":                        "Go (the version in `go.mod`)",
			"apps/strait/build/runtimes/golang.Dockerfile": "ARG GO_VERSION=" + minor + "\n",
		} {
			assert.Contains(t, string(repoFile(t, file)), want, file)
		}

		// A cached tool binary built by another release must not be reused.
		keys := regexp.MustCompile(`\bgo\d+\.\d+(\.\d+)?\b`).FindAllString(string(repoFile(t, ".github/workflows/security.yml")), -1)
		require.NotEmpty(t, keys)
		for _, key := range keys {
			assert.Equal(t, "go"+release, key, "security.yml tool cache key")
		}

		workflows, err := filepath.Glob(filepath.Join("..", "..", "..", "..", ".github", "workflows", "*.yml"))
		require.NoError(t, err)
		require.NotEmpty(t, workflows)
		for _, workflow := range workflows {
			content, err := os.ReadFile(workflow)
			require.NoError(t, err)
			assert.NotContains(t, string(content), "go-version:", "%s must install Go from go.mod", workflow)
		}
	})

	t.Run("go.mod names the latest stable release", func(t *testing.T) {
		t.Parallel()
		requireLatestCheck(t)
		stable := regexp.MustCompile(`^v0\.0\.1-go(\d+\.\d+\.\d+)\.linux-amd64$`)
		toolchain := listModules(t, "-versions", "golang.org/toolchain")
		require.Len(t, toolchain, 1)

		latest := ""
		for _, v := range toolchain[0].Versions {
			if m := stable.FindStringSubmatch(v); len(m) > 0 && version.Compare("go"+m[1], "go"+latest) > 0 {
				latest = m[1]
			}
		}
		require.NotEmpty(t, latest)
		assert.Equal(t, latest, readGoMod(t).Go)
	})
}

var majorSuffixRE = regexp.MustCompile(`^(.*?)(/v|\.v)(\d+)$`)

// nextMajor is the module path the major release after path would have.
func nextMajor(path string) string {
	m := majorSuffixRE.FindStringSubmatch(path)
	if len(m) == 0 || (m[2] == ".v" && !strings.HasPrefix(path, "gopkg.in/")) {
		return path + "/v2"
	}
	major, err := strconv.Atoi(m[3])
	if err != nil {
		return path + "/v2"
	}
	return m[1] + m[2] + strconv.Itoa(major+1)
}

func TestTOOL056_NoModuleIsBehindItsLatestRelease(t *testing.T) {
	t.Parallel()

	t.Run("the next major has its own path", func(t *testing.T) {
		t.Parallel()
		for path, want := range map[string]string{
			"example.com/a":      "example.com/a/v2",
			"example.com/a/v6":   "example.com/a/v7",
			"example.com/a.v2":   "example.com/a.v2/v2",
			"gopkg.in/yaml.v3":   "gopkg.in/yaml.v4",
			"go.yaml.in/yaml/v4": "go.yaml.in/yaml/v5",
		} {
			assert.Equal(t, want, nextMajor(path), path)
		}
	})

	t.Run("every requirement is at its latest release", func(t *testing.T) {
		t.Parallel()
		requireLatestCheck(t)
		mod := readGoMod(t)
		required := make([]string, 0, len(mod.Require))
		var majors, direct []string
		for _, r := range mod.Require {
			required = append(required, r.Path)
			if !r.Indirect {
				direct = append(direct, r.Path)
				majors = append(majors, nextMajor(r.Path)+"@latest")
			}
		}
		require.NotEmpty(t, direct)

		behind := map[string]string{}
		for _, m := range listModules(t, append([]string{"-u"}, required...)...) {
			if m.Update != nil {
				behind[m.Path] = m.Version + " is behind " + m.Update.Version
			}
		}
		// A newer major is another module, which -u does not report. -e keeps
		// the query going past the paths that do not exist.
		newer := listModules(t, append([]string{"-e"}, majors...)...)
		require.Len(t, newer, len(majors))
		for i, m := range newer {
			if m.Error == nil {
				behind[direct[i]] = "has a newer major, " + m.Path + " " + m.Version
				continue
			}
			// Only an answer that the module does not exist rules a major out.
			require.Regexp(t, `404 Not Found|410 Gone|no matching versions`, m.Error.Err)
		}

		for path, how := range behind {
			assert.Contains(t, heldBackModules, path, "%s %s: upgrade it, or list why not", path, how)
		}
		for path := range heldBackModules {
			assert.Contains(t, behind, path, "%s is no longer behind: remove it from heldBackModules", path)
		}
	})
}
