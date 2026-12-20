package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"strait/internal/domain"
)

// secRepoRoot returns the repository root, found from this package directory.
func secRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(dir, ".github", "workflows"))
	require.NoError(t, err, "the repository root must hold .github/workflows")
	return dir
}

// secTestFuncs returns the names of every Test function under internal/.
func secTestFuncs(t *testing.T) map[string]string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "internal"))
	require.NoError(t, err)
	funcs := map[string]string{}
	require.NoError(t, filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, perr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if perr != nil {
			return nil //nolint:nilerr // a file that does not parse is skipped, not a test failure
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && strings.HasPrefix(fn.Name.Name, "Test") {
				funcs[fn.Name.Name] = path
			}
		}
		return nil
	}))
	return funcs
}

// secFixedFindings lists the security findings fixed in the hardening phase,
// each with the regression test that fails without its fix. A fix without an
// entry here has no test that names it.
var secFixedFindings = []struct {
	ID    string
	Title string
	Tests []string
}{
	{"SEC-F-01", "pipeline version and active-version routes served another project's data", []string{"TestSecuritySweepTenantIsolation"}},
	{"SEC-F-02", "a trailing dot let a blocked host through the SSRF guard", []string{"TestSecuritySweepAddressClasses"}},
	{"SEC-F-03", "log drain auth_config was stored in plaintext", []string{"TestLogDrainAuthConfigSealing"}},
	{"SEC-F-04", "chat and email notifications repeated the whole event payload", []string{"TestSecurityNotificationContent"}},
	{"SEC-F-05", "error reports and spans kept request URLs, user data, and frame variables", []string{"TestSecurityErrorReports", "TestSecuritySpanAttributes"}},
	{"SEC-F-06", "the runs CSV export did not escape formula cells", []string{"TestSecurityCSVExports"}},
	{"SEC-F-07", "a condition nested tens of thousands of levels held a worker for tens of seconds", []string{"TestSecurityConditionLanguage"}},
	{"SEC-F-08", "event text could mention people in Slack and Discord and add email headers", []string{"TestSecurityNotificationInjection"}},
	{"SEC-F-09", "an oversize request body was read as a truncated document and refused with 400", []string{"TestSecurityOversizeBodies"}},
	{"SEC-F-10", "event dispatch, prefix send, and reschedule had no payload size cap", []string{"TestSecurityPayloadCaps"}},
}

// TestSecurityFindingRegistry keeps the list of fixed findings tied to real
// tests.
func TestSecurityFindingRegistry(t *testing.T) {
	t.Parallel()
	t.Run("SEC-084 every fixed finding names a regression test that exists", func(t *testing.T) {
		t.Parallel()
		funcs := secTestFuncs(t)
		seen := map[string]bool{}
		for _, f := range secFixedFindings {
			assert.False(t, seen[f.ID], "%s is listed twice", f.ID)
			seen[f.ID] = true
			assert.NotEmpty(t, f.Tests, "%s has no regression test", f.ID)
			for _, name := range f.Tests {
				assert.Contains(t, funcs, name, "%s: regression test %s does not exist", f.ID, name)
			}
		}
	})
}

// secPentestCases maps each case of the API pentest file to the sweep that
// now covers it.
var secPentestCases = map[string]string{
	"TestPentest_CreateJob_MaxAttemptsZero_SilentDefault": "TestSecurityIntegerBoundaries",
	"TestPentest_UpdateJob_TimeoutSecsExceeds86400":       "TestSecurityIntegerBoundaries",
	"TestPentest_UpdateJob_TimeoutSecs86400_Allowed":      "TestSecurityIntegerBoundaries",
	"TestPentest_CrossTenant_JobIsolation":                "TestSecuritySweepTenantIsolation",
	"TestPentest_AuthBypass":                              "TestSecurityAuthBypassSweep",
	"TestPentest_ScopeEscalation_ReadOnlyCannotWrite":     "TestSecurityScopeSweep",
	"TestPentest_SSRF_InternalIPsRejected":                "TestSecurityOutboundURLFields",
	"TestPentest_PayloadSizeLimit":                        "TestSecurityPayloadCaps",
	"TestPentest_DuplicateSlug_Returns409_REST096":        "TestSecurityIntegerBoundaries",
	"TestPentest_IntegerBoundaries":                       "TestSecurityIntegerBoundaries",
	"TestPentest_TagLimits":                               "TestSecurityIntegerBoundaries",
}

// TestSecurityPentestMapping checks no pentest case is left without a sweep.
func TestSecurityPentestMapping(t *testing.T) {
	t.Parallel()
	t.Run("SEC-082 every pentest validation case is covered by a sweep that exists", func(t *testing.T) {
		t.Parallel()
		file, err := parser.ParseFile(token.NewFileSet(), "pentest_validation_test.go", nil, 0)
		require.NoError(t, err)
		var cases []string
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && strings.HasPrefix(fn.Name.Name, "TestPentest_") {
				cases = append(cases, fn.Name.Name)
			}
		}
		sort.Strings(cases)
		require.NotEmpty(t, cases)

		funcs := secTestFuncs(t)
		for _, c := range cases {
			sweep, ok := secPentestCases[c]
			assert.True(t, ok, "%s has no sweep: map it in secPentestCases", c)
			assert.Contains(t, funcs, sweep, "%s maps to %s, which does not exist", c, sweep)
		}
		for c := range secPentestCases {
			assert.Contains(t, cases, c, "secPentestCases names %s, which is not in the pentest file", c)
		}
	})
}

// TestSecurityAuthBypassSweep tries every route without valid credentials.
func TestSecurityAuthBypassSweep(t *testing.T) {
	t.Parallel()
	srv, st := newSecSweepServer(t)

	t.Run("SEC-082 every route refuses missing and malformed credentials with 401 and reads nothing", func(t *testing.T) {
		t.Parallel()
		auths := map[string]string{
			"none":             "",
			"empty bearer":     "Bearer ",
			"malformed bearer": "Bearer xxx",
			"basic":            "Basic dGVzdDp0ZXN0",
			"wrong secret":     "X-Internal-Secret",
		}
		checked := 0
		for _, rt := range secSweepRoutes(t, srv) {
			path, _ := secSweepPath(rt.Route)
			for name, auth := range auths {
				start := st.callCount()
				r := httptest.NewRequestWithContext(t.Context(), rt.Method, path, strings.NewReader("{}"))
				r.Header.Set("Content-Type", "application/json")
				switch name {
				case "none":
				case "wrong secret":
					r.Header.Set("X-Internal-Secret", "not-the-secret")
				default:
					r.Header.Set("Authorization", auth)
				}
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)
				checked++
				if secAuthPublicRoute(rt) {
					continue
				}
				assert.Equal(t, secRefusedStatus(rt), w.Code, "%s with %s credentials", secSweepName(rt), name)
				assert.Zero(t, st.callCount()-start-secAuthLookups(st, start), "%s with %s credentials reached the store", secSweepName(rt), name)
			}
		}
		assert.Greater(t, checked, 500)
	})
}

// secRefusedStatus is how a route refuses a caller with no valid credential. The instance plane says that the
// route is not there.
func secRefusedStatus(rt secSweepRoute) int {
	if strings.HasPrefix(rt.Route, instancePrefix+"/") {
		return http.StatusNotFound
	}
	return http.StatusUnauthorized
}

// secAuthPublicRoute reports whether a route answers without credentials on
// purpose.
func secAuthPublicRoute(rt secSweepRoute) bool {
	switch rt.Route {
	case "/openapi.json", "/openapi.yaml", "/docs", "/reference", "/health", "/health/ready", "/metrics":
		return true
	}
	return strings.HasPrefix(rt.Route, "/.well-known/") || rt.Route == "/v2/device-codes" || strings.HasPrefix(rt.Route, "/v2/device-codes/token") || strings.HasPrefix(rt.Route, "/schemas") || strings.HasPrefix(rt.Route, "/reference")
}

// secAuthLookups counts the store calls since start that look a credential
// up: a request with a bad key may read the key, never a resource.
func secAuthLookups(st *secSweepStore, start int) int {
	st.mu.Lock()
	defer st.mu.Unlock()
	n := 0
	for _, c := range st.calls[start:] {
		if strings.Contains(c.Method, "APIKey") || strings.Contains(c.Method, "ApiKey") {
			n++
		}
	}
	return n
}

// TestSecurityCIGates reads the workflows that guard pull requests and checks
// the secret scan, the dependency audit, the linter, and the workflow linter
// each run, fail the job on a finding, and cannot be skipped by a flag.
func TestSecurityCIGates(t *testing.T) {
	t.Parallel()
	root := secRepoRoot(t)

	type workflow struct {
		On   map[string]any `yaml:"on"`
		Jobs map[string]struct {
			ContinueOnError any `yaml:"continue-on-error"` //nolint:tagliatelle // GitHub Actions names the key.
			If              string
			Uses            string
			Steps           []struct {
				Name            string `yaml:"name"`
				Run             string `yaml:"run"`
				Uses            string `yaml:"uses"`
				ContinueOnError any    `yaml:"continue-on-error"` //nolint:tagliatelle // GitHub Actions names the key.
				With            map[string]any
			}
		} `yaml:"jobs"`
	}
	load := func(t *testing.T, name string) (workflow, string) {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(root, ".github", "workflows", name))
		require.NoError(t, err)
		var wf workflow
		require.NoError(t, yaml.Unmarshal(raw, &wf))
		return wf, string(raw)
	}
	runsOnChange := func(wf workflow) bool {
		_, push := wf.On["push"]
		_, pr := wf.On["pull_request"]
		return push || pr
	}
	noSoftFail := func(t *testing.T, wf workflow, file string) {
		t.Helper()
		for job, j := range wf.Jobs {
			assert.Nil(t, j.ContinueOnError, "%s job %s must not continue on error", file, job)
			for _, s := range j.Steps {
				assert.Nil(t, s.ContinueOnError, "%s job %s step %q must not continue on error", file, job, s.Name)
			}
		}
	}

	// runsOnPullRequests checks that ci.yml, which no path or branch filter
	// narrows, runs the workflow as one of its jobs.
	runsOnPullRequests := func(t *testing.T, name string) {
		t.Helper()
		ci, _ := load(t, "ci.yml")
		require.Contains(t, ci.On, "pull_request")
		trigger, ok := ci.On["pull_request"].(map[string]any)
		require.True(t, ok)
		for _, filter := range []string{"paths", "paths-ignore", "branches", "branches-ignore"} {
			assert.NotContains(t, trigger, filter, "ci.yml must see every pull request")
		}
		noSoftFail(t, ci, "ci.yml")
		var callers []string
		for job, j := range ci.Jobs {
			if j.Uses == "$/.github/workflows/"+name {
				callers = append(callers, job)
			}
		}
		assert.NotEmpty(t, callers, "ci.yml must run %s", name)
	}

	t.Run("SEC-085 the secret scan runs on every push and pull request and fails on a finding", func(t *testing.T) {
		t.Parallel()
		const script = ".github/scripts/gitleaks.sh"
		wf, raw := load(t, "secret-scan.yml")
		assert.True(t, runsOnChange(wf))
		assert.Contains(t, raw, "run: "+script)
		noSoftFail(t, wf, "secret-scan.yml")

		// A pull request runs the same script as one of the static checks.
		static, raw := load(t, "static.yml")
		runsOnPullRequests(t, "static.yml")
		assert.Contains(t, raw, `"secrets=`+script+`"`)
		noSoftFail(t, static, "static.yml")

		scan, err := os.ReadFile(filepath.Join(root, ".github", "scripts", "gitleaks.sh"))
		require.NoError(t, err)
		assert.Contains(t, string(scan), "set -euo pipefail")
		assert.Contains(t, string(scan), "gitleaks detect")
		assert.Contains(t, string(scan), "--exit-code=1")
		assert.Contains(t, string(scan), "--config=apps/strait/.gitleaks.toml")
		cfg, err := os.Stat(filepath.Join(root, "apps", "strait", ".gitleaks.toml"))
		require.NoError(t, err)
		assert.NotZero(t, cfg.Size())
	})

	t.Run("SEC-085 the dependency audit runs govulncheck over every package", func(t *testing.T) {
		t.Parallel()
		wf, raw := load(t, "security.yml")
		runsOnPullRequests(t, "security.yml")
		assert.Contains(t, raw, "govulncheck ./...")
		noSoftFail(t, wf, "security.yml")
	})

	t.Run("SEC-085 the linter runs golangci-lint with no soft failure", func(t *testing.T) {
		t.Parallel()
		wf, raw := load(t, "lint.yml")
		runsOnPullRequests(t, "lint.yml")
		assert.Contains(t, raw, "golangci/golangci-lint-action")
		noSoftFail(t, wf, "lint.yml")
		_, err := os.Stat(filepath.Join(root, "apps", "strait", ".golangci.yml"))
		assert.NoError(t, err)
	})

	t.Run("SEC-085 the workflow linter runs zizmor on pull requests", func(t *testing.T) {
		t.Parallel()
		wf, raw := load(t, "static.yml")
		runsOnPullRequests(t, "static.yml")
		assert.Contains(t, raw, "zizmorcore/zizmor-action")
		noSoftFail(t, wf, "static.yml")
	})

	t.Run("SEC-085 the local hooks scan staged files and pushed commits for secrets", func(t *testing.T) {
		t.Parallel()
		raw, err := os.ReadFile(filepath.Join(root, "lefthook.yml"))
		require.NoError(t, err)
		text := string(raw)
		assert.Contains(t, text, "gitleaks protect --staged")
		assert.Contains(t, text, "gitleaks detect --source=.")
		assert.Contains(t, text, "zizmor")
	})
}

// secScopeOpenRoutes lists routes a key with no matching scope may still call:
// each acts on the caller's own identity or checks scope in the handler.
var secScopeOpenRoutes = map[string]string{}

// TestSecurityScopeSweep calls every route with an API key that holds a scope
// no route asks for.
func TestSecurityScopeSweep(t *testing.T) {
	t.Parallel()
	srv, st := newSecSweepServer(t)
	st.GetAPIKeyByHashFunc = func(_ context.Context, _ string) (*domain.APIKey, error) {
		return &domain.APIKey{ID: "key-scoped", ProjectID: secSweepOwner, Scopes: []string{"scope:that:no:route:asks:for"}}, nil
	}
	bodies := newSecSweepBodies(t, srv)
	bodies.projectValue = secSweepOwner

	t.Run("SEC-082 a key without the needed scope is refused with 403 on every route that asks for one", func(t *testing.T) {
		t.Parallel()
		var open []string
		forbidden := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if secAuthPublicRoute(rt) {
				continue
			}
			path, _ := secSweepPath(rt.Route)
			body := bodies.forRoute(rt.Method, rt.Route)
			if body == "" && rt.Method != http.MethodGet && rt.Method != http.MethodDelete {
				body = "{}"
			}
			start := st.callCount()
			r := httptest.NewRequestWithContext(t.Context(), rt.Method, path, strings.NewReader(body))
			r.Header.Set("Authorization", "Bearer strait_scoped_key_value")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)

			if w.Code == http.StatusForbidden || (w.Code == http.StatusNotFound && secRefusedStatus(rt) == http.StatusNotFound) {
				forbidden++
				for _, c := range st.mutationsSince(start) {
					assert.Equal(t, "TouchAPIKeyLastUsed", c.Method, "%s wrote after a refusal", secSweepName(rt))
				}
				continue
			}
			if rt.Method != http.MethodGet {
				open = append(open, fmt.Sprintf("%s -> %d", secSweepName(rt), w.Code))
			}
		}
		assert.Greater(t, forbidden, 100, "the sweep must reach the routes that ask for a scope")
		sort.Strings(open)
		for _, route := range open {
			name, _, _ := strings.Cut(route, " ->")
			_, reviewed := secScopeOpenRoutes[name]
			assert.True(t, reviewed, "write route answered a key with no matching scope: %s", route)
		}
	})
}

// secIntegerProperties returns the top-level integer and number properties of
// the JSON request body of an operation.
func secIntegerProperties(b *secSweepBodies, method, route string) []string {
	paths, _ := b.doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[route].(map[string]any)
	}
	op, _ := item[strings.ToLower(method)].(map[string]any)
	rb, _ := op["requestBody"].(map[string]any)
	content, _ := rb["content"].(map[string]any)
	js, _ := content["application/json"].(map[string]any)
	schema, _ := js["schema"].(map[string]any)
	if schema == nil {
		return nil
	}
	props, _ := b.resolve(schema)["properties"].(map[string]any)
	var out []string
	for name, raw := range props {
		prop, _ := raw.(map[string]any)
		if prop == nil {
			continue
		}
		if kind := schemaType(b.resolve(prop)); kind == "integer" || kind == "number" {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// TestSecurityIntegerBoundaries sets every numeric body field of every write
// route to the values that break arithmetic.
func TestSecurityIntegerBoundaries(t *testing.T) {
	t.Parallel()
	srv, st := newSecSweepServer(t)
	bodies := newSecSweepBodies(t, srv)
	bodies.projectValue = secSweepOwner

	t.Run("SEC-082 zero, negative, overflowing, and fractional numbers never cause a server error", func(t *testing.T) {
		t.Parallel()
		values := []string{"0", "-1", "2147483647", "2147483648", "9223372036854775807", "-9223372036854775808", "1e30", "-1e30", "0.5"}
		sent := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
				continue
			}
			props := secIntegerProperties(bodies, rt.Method, rt.Route)
			if len(props) == 0 {
				continue
			}
			path, _ := secSweepPath(rt.Route)
			base := bodies.forRoute(rt.Method, rt.Route)
			baseline := httptest.NewRecorder()
			srv.ServeHTTP(baseline, secSweepRequest(rt.Method, path, secSweepOwner, base))

			for _, prop := range props {
				for _, value := range values {
					var doc map[string]json.RawMessage
					if json.Unmarshal([]byte(base), &doc) != nil {
						doc = map[string]json.RawMessage{}
					}
					doc[prop] = json.RawMessage(value)
					encoded, err := json.Marshal(doc)
					require.NoError(t, err)

					start := st.callCount()
					w := httptest.NewRecorder()
					srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepOwner, string(encoded)))
					sent++
					if w.Code >= 500 && baseline.Code < 500 {
						t.Errorf("%s: %s=%s turned a %d into a %d: %s", secSweepName(rt), prop, value, baseline.Code, w.Code, w.Body.String())
					}
					if w.Code >= 400 && w.Code < 500 {
						assert.Empty(t, st.mutationsSince(start), "%s: %s=%s wrote after a %d", secSweepName(rt), prop, value, w.Code)
					}
				}
			}
		}
		assert.Greater(t, sent, 200, "the sweep must reach numeric fields")
	})
}
