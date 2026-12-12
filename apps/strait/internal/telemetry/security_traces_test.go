package telemetry

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secTracesCanary is the secret planted in every field of an error report.
const secTracesCanary = "CANARY-SENTRY-SECRET"

func secTracesEvent() *sentry.Event {
	secret := "Bearer " + secTracesCanary
	return &sentry.Event{
		Message:     "failed " + secret,
		Transaction: "POST /v1/jobs",
		Request: &sentry.Request{
			URL:         "https://api.example.com/v1/jobs?token=" + secTracesCanary,
			Headers:     map[string]string{"Authorization": secret, "X-Api-Key": secTracesCanary},
			Cookies:     "session=" + secTracesCanary,
			Data:        `{"password":"` + secTracesCanary + `"}`,
			QueryString: "token=" + secTracesCanary,
			Env:         map[string]string{"SECRET": secTracesCanary},
		},
		Exception: []sentry.Exception{{
			Type:  "error",
			Value: secret,
			Stacktrace: &sentry.Stacktrace{Frames: []sentry.Frame{{
				Function: "handler",
				Vars:     map[string]any{"password": secTracesCanary, "payload": secTracesCanary},
			}}},
		}},
		Tags:     map[string]string{"authorization": secret},
		User:     sentry.User{Email: "user@example.com", IPAddress: "203.0.113.9", Username: "someone", Data: map[string]string{"token": secTracesCanary}},
		Contexts: map[string]sentry.Context{"extra": {"password": secTracesCanary, "nested": map[string]any{"secret": secTracesCanary}}},
		Breadcrumbs: []*sentry.Breadcrumb{{
			Message: "calling https://user:" + secTracesCanary + "@example.com/hook",
			Data:    map[string]any{"authorization": secret, "url": "https://example.com/?api_key=" + secTracesCanary},
		}},
		Spans: []*sentry.Span{{
			Description: "POST https://example.com/hook?token=" + secTracesCanary,
			Data:        map[string]any{"http.request.body": secTracesCanary, "db.statement": "SELECT 1 WHERE token = '" + secTracesCanary + "'"},
			Tags:        map[string]string{"authorization": secret},
		}},
	}
}

// secTracesText renders every string reachable from the event.
func secTracesText(event *sentry.Event) string {
	return fmt.Sprintf("%#v", *event) + fmt.Sprintf("%#v", event.Request) + fmt.Sprintf("%#v", event.Exception) +
		fmt.Sprintf("%#v", event.Breadcrumbs) + func() string {
		var sb strings.Builder
		for _, e := range event.Exception {
			if e.Stacktrace != nil {
				for i := range e.Stacktrace.Frames {
					f := &e.Stacktrace.Frames[i]
					fmt.Fprintf(&sb, "%#v", f.Vars)
				}
			}
		}
		for _, b := range event.Breadcrumbs {
			if b != nil {
				fmt.Fprintf(&sb, "%s %#v", b.Message, b.Data)
			}
		}
		for _, s := range event.Spans {
			if s != nil {
				fmt.Fprintf(&sb, "%s %#v %#v", s.Description, s.Data, s.Tags)
			}
		}
		return sb.String()
	}()
}

// TestSecurityErrorReports pins that an error report or trace sent to Sentry
// holds no secret or payload, whichever field a caller put it in.
func TestSecurityErrorReports(t *testing.T) {
	t.Parallel()

	t.Run("SEC-039 an error report is scrubbed in every field before it is sent", func(t *testing.T) {
		t.Parallel()

		got := BeforeSend(secTracesEvent(), &sentry.EventHint{OriginalException: errors.New("boom")})
		require.NotNil(t, got)
		assert.NotContains(t, secTracesText(got), secTracesCanary)
	})

	t.Run("SEC-039 a transaction is scrubbed in every field before it is sent", func(t *testing.T) {
		t.Parallel()

		got := BeforeSendTransaction(secTracesEvent(), nil)
		require.NotNil(t, got)
		assert.NotContains(t, secTracesText(got), secTracesCanary)
	})

	t.Run("SEC-039 a breadcrumb is scrubbed before it is kept", func(t *testing.T) {
		t.Parallel()

		got := BeforeBreadcrumb(&sentry.Breadcrumb{
			Message: "calling https://example.com/hook?token=" + secTracesCanary,
			Data:    map[string]any{"authorization": "Bearer " + secTracesCanary, "body": secTracesCanary},
		}, nil)
		if got != nil {
			assert.NotContains(t, fmt.Sprintf("%#v", *got), secTracesCanary)
		}
	})
}

// secTracesSpanKey matches a span attribute name that would carry a secret or
// a customer payload.
var secTracesSpanKey = regexp.MustCompile(`(?i)(secret|payload|token|password|passwd|authorization|credential|api_?key|private_?key|cookie|body|header|input|output|env_?var|variables)`)

// secTracesSpanKeyAllowed names span attribute keys that match the pattern and
// carry no secret.
var secTracesSpanKeyAllowed = map[string]string{}

// TestSecuritySpanAttributes scans every span attribute the server sets and
// fails on one whose name says it holds a secret or a payload.
func TestSecuritySpanAttributes(t *testing.T) {
	t.Parallel()

	t.Run("SEC-039 no span attribute is named for a secret or a payload", func(t *testing.T) {
		t.Parallel()

		root := filepath.Join("..", "..")
		var keys []string
		files := 0
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				switch d.Name() {
				case "node_modules", "vendor", ".git", "testdata":
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, src, 0)
			if err != nil {
				return nil //nolint:nilerr // a file that does not parse is skipped, not a test failure
			}
			files++
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, ok := sel.X.(*ast.Ident)
				if !ok || pkg.Name != "attribute" {
					return true
				}
				lit, ok := call.Args[0].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				if key, err := strconv.Unquote(lit.Value); err == nil {
					keys = append(keys, key+" ("+path+")")
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
		require.Greater(t, files, 100, "the scan must reach the server's source")
		require.Greater(t, len(keys), 20, "the scan must find span attributes")

		sort.Strings(keys)
		for _, entry := range keys {
			key, _, found := strings.Cut(entry, " (")
			require.True(t, found, entry)
			if _, ok := secTracesSpanKeyAllowed[key]; ok {
				continue
			}
			assert.False(t, secTracesSpanKey.MatchString(key), "span attribute %s holds a name that says secret or payload", entry)
		}
	})
}
