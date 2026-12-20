package httputil

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sweepAddressClasses is every address class a customer URL must never reach,
// one literal per class. Each is refused at create time (ValidateExternalURL)
// and at call time (the guarded dialer).
var sweepAddressClasses = []struct {
	class string
	host  string
}{
	{"loopback v4", "127.0.0.1"},
	{"loopback v4 high", "127.255.255.254"},
	{"loopback v6", "[::1]"},
	{"private 10/8", "10.1.2.3"},
	{"private 172.16/12", "172.20.0.9"},
	{"private 192.168/16", "192.168.10.10"},
	{"unique local v6", "[fd12:3456:789a::1]"},
	{"link-local v4", "169.254.10.10"},
	{"link-local v6", "[fe80::1]"},
	{"cloud metadata", "169.254.169.254"},
	{"cloud metadata ipv4-mapped", "[::ffff:169.254.169.254]"},
	{"cloud metadata nat64", "[64:ff9b::a9fe:a9fe]"},
	{"cloud metadata 6to4", "[2002:a9fe:a9fe::]"},
	{"cloud metadata ipv4-compatible", "[::169.254.169.254]"},
	{"carrier-grade nat low", "100.64.0.1"},
	{"carrier-grade nat high", "100.127.255.254"},
	{"unspecified", "0.0.0.0"},
	{"multicast", "224.0.0.251"},
	{"broadcast", "255.255.255.255"},
}

func withSweepDNS(t *testing.T, answers map[string][]string) {
	t.Helper()
	restore := SetLookupHostForTest(func(host string) ([]string, error) {
		if a, ok := answers[host]; ok {
			return a, nil
		}
		return nil, errors.New("no such host")
	})
	t.Cleanup(restore)
}

//nolint:paralleltest // changes the package variable lookupHost
func TestSecuritySweepAddressClasses(t *testing.T) {
	withSweepDNS(t, nil)

	for _, ac := range sweepAddressClasses {
		id := "SEC-017"
		switch {
		case strings.Contains(ac.class, "metadata"):
			id = "SEC-018"
		case strings.Contains(ac.class, "carrier"):
			id = "SEC-019"
		}
		t.Run(id+" "+ac.class+" is refused at create time", func(t *testing.T) {
			for _, scheme := range []string{"http", "https"} {
				err := Strict().Validate(context.Background(), scheme+"://"+ac.host+"/hook")
				assert.Error(t, err, "%s://%s was accepted", scheme, ac.host)
			}
		})
		t.Run(id+" "+ac.class+" is refused at call time", func(t *testing.T) {
			host := strings.Trim(ac.host, "[]")
			_, err := testSafeDial(nil)(context.Background(), "tcp", net.JoinHostPort(host, "443"))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "ssrf:", "the refusal must come from the guard, not the network")
		})
	}

	t.Run("SEC-017 a public address is accepted by the same checks", func(t *testing.T) {
		require.NoError(t, Strict().Validate(context.Background(), "https://93.184.216.34/hook"))
		require.NoError(t, Strict().Validate(context.Background(), "https://[2606:2800:220:1:248:1893:25c8:1946]/hook"))
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestSecuritySweepEncodedHosts(t *testing.T) {
	// A resolver that would hand back a public answer for any name proves the
	// guard does not lean on DNS to refuse a spelled-out loopback or metadata
	// host.
	restore := SetLookupHostForTest(func(string) ([]string, error) { return []string{"93.184.216.34"}, nil })
	t.Cleanup(restore)

	hosts := []struct{ name, host string }{
		{"decimal loopback with leading zeros", "0177.0.0.1"},
		{"octal metadata", "0251.0376.0251.0376"},
		{"hex loopback", "0x7f.0.0.1"},
		{"hex metadata", "0xA9.0xFE.0xA9.0xFE"},
		{"localhost", "localhost"},
		{"localhost with trailing dot", "localhost."},
		{"localhost mixed case with trailing dot", "LocalHost."},
		{"gcp metadata with trailing dot", "metadata.google.internal."},
		{"ipv4-mapped ipv6 loopback", "[::ffff:127.0.0.1]"},
		{"ipv4-mapped ipv6 hex form", "[::ffff:7f00:1]"},
	}
	for _, h := range hosts {
		t.Run("SEC-022 "+h.name+" is refused", func(t *testing.T) {
			require.Error(t, Strict().Validate(context.Background(), "http://"+h.host+"/"), "create time")
			_, err := testSafeDial(nil)(context.Background(), "tcp", net.JoinHostPort(strings.Trim(h.host, "[]"), "80"))
			assert.Error(t, err, "call time")
		})
	}

	t.Run("SEC-022 userinfo cannot hide the real host", func(t *testing.T) {
		for _, raw := range []string{
			"http://93.184.216.34@127.0.0.1/",
			"http://example.com:80@169.254.169.254/",
			"http://user:pass@localhost/",
			"http://127.0.0.1:80\\@example.com/",
		} {
			assert.Error(t, Strict().Validate(context.Background(), raw), "%s was accepted", raw)
		}
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestSecuritySweepDNSRebinding(t *testing.T) {
	t.Run("SEC-020 a name that turns private after create is refused at call time", func(t *testing.T) {
		var phase atomic.Int32
		restore := SetLookupHostForTest(func(host string) ([]string, error) {
			if host != "rebind.example" {
				return nil, errors.New("no such host")
			}
			if phase.Load() == 0 {
				return []string{"93.184.216.34"}, nil
			}
			return []string{"10.0.0.5"}, nil
		})
		t.Cleanup(restore)

		require.NoError(t, Strict().Validate(context.Background(), "https://rebind.example/hook"), "public at create time")

		phase.Store(1)
		_, err := testSafeDial(nil)(context.Background(), "tcp", "rebind.example:443")
		require.Error(t, err, "private at call time")
		assert.Contains(t, err.Error(), "ssrf:")
		assert.NotContains(t, err.Error(), "10.0.0.5", "the refusal must not disclose the internal address")
	})

	t.Run("SEC-020 one public answer does not hide a private one", func(t *testing.T) {
		withSweepDNS(t, map[string][]string{"mixed.example": {"93.184.216.34", "169.254.169.254"}})
		require.Error(t, Strict().Validate(context.Background(), "https://mixed.example/"))
		_, err := testSafeDial(nil)(context.Background(), "tcp", "mixed.example:443")
		assert.Error(t, err)
	})

	t.Run("SEC-020 the vetted address is the one dialed and DNS is asked once", func(t *testing.T) {
		var lookups atomic.Int32
		restore := SetLookupHostForTest(func(_ string) ([]string, error) {
			lookups.Add(1)
			return []string{"93.184.216.34"}, nil
		})
		t.Cleanup(restore)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := testSafeDial(nil)(ctx, "tcp", "pinned.example:443")
		require.Error(t, err, "the sandbox has no route to the vetted address")
		assert.NotContains(t, err.Error(), "ssrf:", "a public answer passes the guard and reaches the dialer")
		assert.Equal(t, int32(1), lookups.Load(), "a second lookup would reopen the rebinding window")
		var opErr *net.OpError
		require.ErrorAs(t, err, &opErr)
		assert.Equal(t, "93.184.216.34:443", opErr.Addr.String(), "the dial must target the vetted IP literal, not the name")
	})
}

func TestSecuritySweepAllowPrivate(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	t.Cleanup(srv.Close)
	addr := strings.TrimPrefix(srv.URL, "http://")

	t.Run("SEC-029 the guard refuses a loopback target by default", func(t *testing.T) {
		t.Parallel()

		_, err := testSafeDial(nil)(context.Background(), "tcp", addr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ssrf:")

		client := &http.Client{Transport: NewExternalTransport(Strict()), Timeout: 2 * time.Second}
		resp, err := getResponse(t, client, srv.URL)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.Error(t, err, "the default transport must not reach a loopback server")
		assert.Contains(t, SanitizeHTTPClientError(err), "ssrf:")
	})

	t.Run("SEC-029 the dial path with the option set reaches a private target", func(t *testing.T) {
		t.Parallel()

		conn, err := testSafeDial(allowAllPrivate)(context.Background(), "tcp", addr)
		require.NoError(t, err)
		_ = conn.Close()

		client := &http.Client{Transport: NewExternalTransport(AllowPrivate(true)), Timeout: 2 * time.Second}
		resp, err := getResponse(t, client, srv.URL)
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})

	t.Run("SEC-029 the option never relaxes create-time validation by itself", func(t *testing.T) {
		t.Parallel()

		assert.Error(t, Strict().Validate(context.Background(), srv.URL), "Validate has no allow flag; callers choose to skip it")
	})
}

// operatorEndpoints are the only files that build an outbound client without the
// guard. Each one calls a URL the operator configures, never a project's, or opens no connection.
var operatorEndpoints = map[string]string{
	"cmd/strait/root.go":                    "the health command calls the URL given on its command line",
	"internal/notification/email_resend.go": "the Resend API base URL is operator configuration",
	"internal/pipelines/test_suites.go":     "a mocked endpoint: its transport answers from memory and opens no connection",
	"internal/telemetry/sentry.go":          "the Sentry DSN is operator configuration",
	// The workflow client runs on customer infrastructure and may import only internal/crypto
	// (internal/depguardcheck). It calls the one API address its Options name, never one from a call,
	// and a self-hosted API is often a private or loopback address the guard would refuse.
	"internal/workflowclient/serve.go": "the Strait API address is customer configuration of the SDK, never one from a call",
}

// unsweptDirs are the guard itself and the suites that call servers they start.
var unsweptDirs = []string{
	"internal/crash/",
	"internal/e2e/",
	"internal/httputil/",
	"internal/loadtest/",
	"internal/testutil/",
	"internal/publicid/publicidtest/",
}

// unguardedCall is one place that could reach a URL without the guard.
type unguardedCall struct {
	file string
	line int
	what string
}

// sweepPackage is the parsed non-test files of one directory.
type sweepPackage struct {
	files map[string]*ast.File
	// constructors are the package level names that return a guarded transport.
	constructors map[string]bool
}

// sweepOutboundCalls reads every non-test Go file under the cmd and internal
// directories of root and returns each client, transport, or dial that does not
// go through this package.
func sweepOutboundCalls(root string) ([]unguardedCall, error) {
	fset := token.NewFileSet()
	packages := map[string]*sweepPackage{}
	for _, top := range []string{"cmd", "internal"} {
		dir := filepath.Join(root, top)
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return fmt.Errorf("relative path of %s: %w", path, err)
			}
			rel = filepath.ToSlash(rel)
			if slices.ContainsFunc(unsweptDirs, func(p string) bool { return strings.HasPrefix(rel, p) }) {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return fmt.Errorf("parse %s: %w", rel, err)
			}
			key := filepath.ToSlash(filepath.Dir(rel))
			if packages[key] == nil {
				packages[key] = &sweepPackage{files: map[string]*ast.File{}, constructors: map[string]bool{}}
			}
			packages[key].files[rel] = file
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s: %w", dir, err)
		}
	}

	var out []unguardedCall
	for _, pkg := range packages {
		pkg.findConstructors()
		for name, file := range pkg.files {
			for _, c := range pkg.unguarded(file) {
				c.file, c.line = name, fset.Position(token.Pos(c.line)).Line
				out = append(out, c)
			}
		}
	}
	slices.SortFunc(out, func(a, b unguardedCall) int {
		if n := strings.Compare(a.file, b.file); n != 0 {
			return n
		}
		return a.line - b.line
	})
	return out, nil
}

// importNames maps the local name of each import of file to its path.
func importNames(file *ast.File) map[string]string {
	out := map[string]string{}
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		name := path[strings.LastIndex(path, "/")+1:]
		if spec.Name != nil {
			name = spec.Name.Name
		}
		out[name] = path
	}
	return out
}

// qualified returns "importpath.Name" for a selector on an imported package.
func qualified(imports map[string]string, e ast.Expr) string {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	ident, ok := sel.X.(*ast.Ident)
	if !ok || imports[ident.Name] == "" {
		return ""
	}
	return imports[ident.Name] + "." + sel.Sel.Name
}

const (
	guardedTransport = "strait/internal/httputil.NewExternalTransport"
	tracedTransport  = "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp.NewTransport"
	// strippedTransport wraps a transport and edits its answers; like
	// tracedTransport it is guarded only when what it wraps is.
	strippedTransport = "strait/internal/httputil.WithoutRedirectLocation"
)

// findConstructors records package variables that alias the guarded constructor,
// then the functions that only ever return a guarded transport.
func (p *sweepPackage) findConstructors() {
	for _, file := range p.files {
		imports := importNames(file)
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gen.Specs {
				value, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, v := range value.Values {
					if i < len(value.Names) && isGuardedConstructor(qualified(imports, v)) {
						p.constructors[value.Names[i].Name] = true
					}
				}
			}
		}
	}
	for changed := true; changed; {
		changed = false
		for _, file := range p.files {
			imports := importNames(file)
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv != nil || fn.Body == nil || p.constructors[fn.Name.Name] {
					continue
				}
				returns, guarded := 0, 0
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if ret, ok := n.(*ast.ReturnStmt); ok {
						returns++
						if len(ret.Results) == 1 && p.guarded(imports, fn.Body, ret.Results[0]) {
							guarded++
						}
					}
					return true
				})
				if returns > 0 && returns == guarded {
					p.constructors[fn.Name.Name] = true
					changed = true
				}
			}
		}
	}
}

// guarded reports whether e is a transport built by this package. A local
// variable counts only when every value assigned to it in body is guarded.
func (p *sweepPackage) guarded(imports map[string]string, body ast.Node, e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.ParenExpr:
		return p.guarded(imports, body, x.X)
	case *ast.CallExpr:
		if isGuardedConstructor(qualified(imports, x.Fun)) {
			return true
		}
		if ident, ok := x.Fun.(*ast.Ident); ok {
			return p.constructors[ident.Name]
		}
		name := qualified(imports, x.Fun)
		return (name == tracedTransport || name == strippedTransport) && len(x.Args) > 0 && p.guarded(imports, body, x.Args[0])
	case *ast.Ident:
		if body == nil {
			return false
		}
		assigned, safe := 0, 0
		ast.Inspect(body, func(n ast.Node) bool {
			assign, ok := n.(*ast.AssignStmt)
			if !ok {
				return true
			}
			for i, lhs := range assign.Lhs {
				ident, ok := lhs.(*ast.Ident)
				if !ok || ident.Name != x.Name {
					continue
				}
				assigned++
				if i < len(assign.Rhs) {
					if _, self := assign.Rhs[i].(*ast.Ident); !self && p.guarded(imports, body, assign.Rhs[i]) {
						safe++
					}
				}
			}
			return true
		})
		return assigned > 0 && assigned == safe
	}
	return false
}

// unguarded returns the offending nodes of file, with the position in line.
func (p *sweepPackage) unguarded(file *ast.File) []unguardedCall {
	imports := importNames(file)
	var out []unguardedCall
	report := func(n ast.Node, what string) {
		out = append(out, unguardedCall{line: int(n.Pos()), what: what})
	}
	for _, decl := range file.Decls {
		var body ast.Node
		if fn, ok := decl.(*ast.FuncDecl); ok {
			body = fn.Body
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CompositeLit:
				switch qualified(imports, x.Type) {
				case "net/http.Transport":
					report(x, "builds an http.Transport")
				case "net/http.Client":
					safe := slices.ContainsFunc(x.Elts, func(elt ast.Expr) bool {
						kv, ok := elt.(*ast.KeyValueExpr)
						if !ok {
							return false
						}
						key, ok := kv.Key.(*ast.Ident)
						return ok && key.Name == "Transport" && p.guarded(imports, body, kv.Value)
					})
					if !safe {
						report(x, "builds an http.Client without the guarded transport")
					}
				}
			case *ast.ValueSpec:
				switch qualified(imports, x.Type) {
				case "net/http.Client", "net/http.Transport":
					report(x, "declares a zero value client or transport")
				}
			case *ast.CallExpr:
				if ident, ok := x.Fun.(*ast.Ident); ok && ident.Name == "new" && len(x.Args) == 1 {
					switch qualified(imports, x.Args[0]) {
					case "net/http.Client", "net/http.Transport":
						report(x, "allocates a zero value client or transport")
					}
				}
			case *ast.AssignStmt:
				for i, lhs := range x.Lhs {
					sel, ok := lhs.(*ast.SelectorExpr)
					if !ok {
						continue
					}
					switch sel.Sel.Name {
					case "DialContext", "DialTLSContext", "Proxy":
						report(x, "replaces "+sel.Sel.Name+" on a transport")
					case "Transport":
						if i >= len(x.Rhs) || !p.guarded(imports, body, x.Rhs[i]) {
							report(x, "replaces a transport with an unguarded one")
						}
					}
				}
			case *ast.SelectorExpr:
				switch name := qualified(imports, x); name {
				case "net/http.DefaultClient", "net/http.DefaultTransport", "net/http.Get",
					"net/http.Post", "net/http.PostForm", "net/http.Head":
					report(x, "uses "+name)
				case "net.Dial", "net.DialTimeout", "net.DialIP", "net.DialTCP", "net.DialUDP",
					"net.DialUnix", "net.Dialer", "crypto/tls.Dial", "crypto/tls.DialWithDialer", "crypto/tls.Dialer":
					report(x, "dials with "+name)
				}
			}
			return true
		})
	}
	return out
}

func TestSecuritySweepOutboundClients(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	calls, err := sweepOutboundCalls(root)
	require.NoError(t, err)

	t.Run("SEC-016 every outbound client goes through the guard", func(t *testing.T) {
		t.Parallel()

		for _, c := range calls {
			if _, operator := operatorEndpoints[c.file]; !operator {
				t.Errorf("%s:%d %s; give it httputil.NewExternalTransport", c.file, c.line, c.what)
			}
		}
	})

	t.Run("SEC-016 every operator endpoint exception is still needed", func(t *testing.T) {
		t.Parallel()

		for file := range operatorEndpoints {
			assert.True(t, slices.ContainsFunc(calls, func(c unguardedCall) bool { return c.file == file }),
				"%s builds no unguarded client any more; remove its exception", file)
		}
	})

	t.Run("SEC-016 the sweep sees each way around the guard", func(t *testing.T) {
		t.Parallel()

		fixture := t.TempDir()
		write := func(rel, body string) {
			full := filepath.Join(fixture, filepath.FromSlash(rel))
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
			require.NoError(t, os.WriteFile(full, []byte(body), 0o600))
		}
		write("internal/a/bad.go", `package a

import (
	"net"
	web "net/http"

	"strait/internal/httputil"
)

var zero web.Client

func f(url string, rt web.RoundTripper) {
	_ = &web.Client{}
	_ = &web.Client{Transport: &web.Transport{}}
	_ = &web.Client{Transport: rt}
	_ = web.DefaultClient
	_, _ = web.Get(url)
	_, _ = net.Dial("tcp", url)
	_ = new(web.Client)
	c := &web.Client{}
	c.Transport = rt
	_ = &web.Client{Transport: httputil.WithoutRedirectLocation(rt)}
	_ = &web.Client{Transport: httputil.WithoutRedirectLocation(web.DefaultTransport)}
}
`)
		found, err := sweepOutboundCalls(fixture)
		require.NoError(t, err)
		lines := map[int]bool{}
		for _, c := range found {
			lines[c.line] = true
		}
		for _, line := range []int{10, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23} {
			assert.True(t, lines[line], "line %d was not reported: %v", line, found)
		}
	})

	t.Run("SEC-016 the sweep accepts the guarded forms", func(t *testing.T) {
		t.Parallel()

		fixture := t.TempDir()
		full := filepath.Join(fixture, "internal", "a", "good.go")
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(`package a

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"strait/internal/httputil"
)

var newTransport = httputil.NewExternalTransport

func tuned() *http.Transport {
	t := httputil.NewExternalTransport(httputil.Strict())
	t.MaxIdleConns = 1
	return t
}

var shared = &http.Client{Transport: otelhttp.NewTransport(tuned())}

func f(tune bool) {
	_ = &http.Client{Transport: httputil.NewExternalTransport(httputil.Strict())}
	_ = &http.Client{Transport: newTransport(httputil.Strict())}
	t := newTransport(httputil.Strict())
	if tune {
		t = httputil.NewExternalTransport(httputil.AllowPrivate(true))
	}
	_ = &http.Client{Transport: t}
	_ = &http.Client{Transport: httputil.WithoutRedirectLocation(t)}
	_ = &http.Client{Transport: httputil.WithoutRedirectLocation(httputil.NewExternalTransport(httputil.Strict()))}
}
`), 0o600))
		found, err := sweepOutboundCalls(fixture)
		require.NoError(t, err)
		assert.Empty(t, found)
	})

	t.Run("SEC-016 the lint fails the build on the unguarded helpers", func(t *testing.T) {
		t.Parallel()

		bin, err := exec.LookPath("golangci-lint")
		if err != nil {
			t.Skip("golangci-lint is not installed")
		}
		config, err := os.ReadFile(filepath.Join(root, ".golangci.yml"))
		require.NoError(t, err)
		fixture := t.TempDir()
		for name, body := range map[string]string{
			"go.mod":        "module strait\n\ngo 1.26\n",
			".golangci.yml": string(config),
			"internal/runs/a.go": "package runs\n\nimport (\n\t\"net\"\n\t\"net/http\"\n)\n\n" +
				"func F() {\n\t_, _ = http.Get(\"x\")\n\t_ = http.DefaultClient\n\t_, _ = net.Dial(\"tcp\", \"x\")\n}\n",
		} {
			full := filepath.Join(fixture, filepath.FromSlash(name))
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
			require.NoError(t, os.WriteFile(full, []byte(body), 0o600))
		}
		cmd := exec.CommandContext(t.Context(), bin, "run", "--enable-only", "forbidigo", "--allow-parallel-runners", "./...")
		cmd.Dir = fixture
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "GOLANGCI_LINT_CACHE="+filepath.Join(t.TempDir(), "cache"))
		out, err := cmd.CombinedOutput()
		require.Error(t, err, string(out))
		for _, symbol := range []string{"http.Get", "http.DefaultClient", "net.Dial"} {
			assert.Contains(t, string(out), symbol)
		}
	})
}

// isGuardedConstructor reports whether name is the constructor of this package
// whose transport carries the dial-time guard, whichever Guard it is given.
func isGuardedConstructor(name string) bool {
	return name == guardedTransport
}
