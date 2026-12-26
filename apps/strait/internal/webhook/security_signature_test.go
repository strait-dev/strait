package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// secSigDocVerify is the verification example from the webhooks guide,
// verbatim. TestSecurityOutboundSignature checks the guide still shows it.
//
//nolint:gocritic // copied verbatim into the signature guide
func secSigDocVerify(payload []byte, timestamp string, signatureHeader string, secret string) bool {
	if !strings.HasPrefix(signatureHeader, "v1=") || timestamp == "" {
		return false
	}
	actualSig := signatureHeader[3:]

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(payload)
	expectedSig := hex.EncodeToString(mac.Sum(nil))

	return hmac.Equal([]byte(actualSig), []byte(expectedSig))
}

// secSigCapture is one delivered request as the receiver saw it.
type secSigCapture struct {
	body      []byte
	timestamp string
	signature string
}

func secSigDeliver(t *testing.T, secret string) secSigCapture {
	t.Helper()
	got := make(chan secSigCapture, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- secSigCapture{body: body, timestamp: r.Header.Get("X-Strait-Timestamp"), signature: r.Header.Get("X-Strait-Signature")}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := &mockDeliveryStore{}
	now := time.Now().Add(-time.Second)
	require.NoError(t, store.CreateWebhookDelivery(context.Background(), &domain.WebhookDelivery{
		ID: "sec-046", WebhookURL: srv.URL, WebhookSecret: secret, Status: domain.WebhookStatusPending,
		MaxAttempts: 1, NextRetryAt: &now, Payload: []byte(`{"event":"run.completed","run_id":"run-1"}`),
	}))
	w := NewDeliveryWorker(store, slog.Default(), WithAllowPrivateEndpoints(true), WithHTTPTransport(2*time.Second, 2*time.Second, 2, 2))
	w.processBatch(context.Background())

	select {
	case c := <-got:
		return c
	case <-time.After(3 * time.Second):
		require.Fail(t, "the receiver saw no request")
		return secSigCapture{}
	}
}

func TestSecurityOutboundSignature(t *testing.T) {
	t.Parallel()

	const secret = "outbound-signing-secret"

	t.Run("SEC-046 a receiver verifies a delivery with the guide example", func(t *testing.T) {
		t.Parallel()

		c := secSigDeliver(t, secret)

		require.NotEmpty(t, c.signature, "a delivery with a secret is signed")
		ts, err := strconv.ParseInt(c.timestamp, 10, 64)
		require.NoError(t, err, "the timestamp header is a unix time")
		assert.WithinDuration(t, time.Now(), time.Unix(ts, 0), time.Minute)
		assert.True(t, secSigDocVerify(c.body, c.timestamp, c.signature, secret))
	})

	t.Run("SEC-046 the guide shows the example that is tested", func(t *testing.T) {
		t.Parallel()

		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "concepts", "webhooks.mdx"))
		require.NoError(t, err)
		_, after, found := strings.Cut(string(raw), "### Verification Example (Go)")
		require.True(t, found, "the guide must keep its verification example")
		_, block, _ := strings.Cut(after, "```go\n")
		block, _, _ = strings.Cut(block, "```")

		file, err := parser.ParseFile(token.NewFileSet(), "", "package p\n"+block, 0)
		require.NoError(t, err, "the guide example must be valid Go")
		var fn *ast.FuncDecl
		for _, d := range file.Decls {
			if f, ok := d.(*ast.FuncDecl); ok && f.Name.Name == "verifySignature" {
				fn = f
			}
		}
		require.NotNil(t, fn, "the guide example is a verifySignature function")

		squash := func(s string) string { return regexp.MustCompile(`\s+`).ReplaceAllString(s, " ") }
		src, err := os.ReadFile("security_signature_test.go")
		require.NoError(t, err)
		_, mine, _ := strings.Cut(string(src), "func secSigDocVerify(")
		mine, _, _ = strings.Cut(mine, "\n}\n")
		_, theirs, _ := strings.Cut(block, "func verifySignature(")
		theirs, _, _ = strings.Cut(theirs, "\n}\n")
		assert.Equal(t, squash(theirs), squash(mine), "the tested function must match the guide")
	})

	t.Run("SEC-054 a delivery changed by one byte fails verification", func(t *testing.T) {
		t.Parallel()

		c := secSigDeliver(t, secret)
		require.True(t, secSigDocVerify(c.body, c.timestamp, c.signature, secret))

		for i := range c.body {
			tampered := append([]byte(nil), c.body...)
			tampered[i] ^= 0x01
			require.False(t, secSigDocVerify(tampered, c.timestamp, c.signature, secret), "byte %d changed", i)
		}
		assert.False(t, secSigDocVerify(c.body, c.timestamp, "v1="+strings.Repeat("0", 64), secret), "a wrong digest fails")
		assert.False(t, secSigDocVerify(c.body, c.timestamp, c.signature, "another-secret"), "a wrong secret fails")
		assert.False(t, secSigDocVerify(c.body, "1", c.signature, secret), "a changed timestamp fails")
		assert.False(t, secSigDocVerify(c.body, c.timestamp, strings.TrimPrefix(c.signature, "v1="), secret), "a header without the version prefix fails")
	})

	t.Run("SEC-046 a delivery with no secret carries no signature", func(t *testing.T) {
		t.Parallel()

		c := secSigDeliver(t, "")
		assert.Empty(t, c.signature)
	})
}

// secSigCompareScope lists the packages whose code compares signatures,
// digests, or secrets received from a caller.
var secSigCompareScope = []string{
	"internal/webhook", "internal/rest", "internal/crypto", "internal/worker", "internal/store",
}

var secSigSecretName = regexp.MustCompile(`(?i)(signature|hmac|digest|sig$|^sig|mac$|^expected|secret|token)`)

// secSigCompareBenign names comparisons the scan flags that hold no received
// credential.
var secSigCompareBenign = map[string]string{
	"regToken":                            "a worker registry generation counter, not a credential",
	"signingSecret and req.WebhookSecret": "two values from the same create request, compared to warn about a duplicate",
}

// TestSecurityConstantTimeCompare scans the code that checks signatures and
// secrets for a comparison that stops at the first differing byte.
func TestSecurityConstantTimeCompare(t *testing.T) {
	t.Parallel()

	t.Run("SEC-049 no signature or secret is compared with an early-exit comparison", func(t *testing.T) {
		t.Parallel()

		scanned := 0
		var findings []string
		for _, dir := range secSigCompareScope {
			err := filepath.Walk(filepath.Join("..", strings.TrimPrefix(dir, "internal/")), func(path string, info os.FileInfo, err error) error {
				if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
					return err
				}
				fset := token.NewFileSet()
				file, perr := parser.ParseFile(fset, path, nil, 0)
				if perr != nil {
					return nil //nolint:nilerr // a file that does not parse is skipped, not a test failure
				}
				scanned++
				ast.Inspect(file, func(n ast.Node) bool {
					switch x := n.(type) {
					case *ast.BinaryExpr:
						if (x.Op == token.EQL || x.Op == token.NEQ) && secSigSuspect(x.X) && secSigSuspect(x.Y) {
							findings = append(findings, fset.Position(x.Pos()).String()+": == on "+secSigName(x.X)+" and "+secSigName(x.Y))
						}
					case *ast.CallExpr:
						sel, ok := x.Fun.(*ast.SelectorExpr)
						if !ok {
							return true
						}
						pkg, _ := sel.X.(*ast.Ident)
						if pkg == nil {
							return true
						}
						switch pkg.Name + "." + sel.Sel.Name {
						case "bytes.Equal", "strings.EqualFold", "strings.Compare", "bytes.Compare", "reflect.DeepEqual":
							for _, a := range x.Args {
								if secSigSuspect(a) {
									findings = append(findings, fset.Position(x.Pos()).String()+": "+pkg.Name+"."+sel.Sel.Name+" on "+secSigName(a))
									break
								}
							}
						}
					}
					return true
				})
				return nil
			})
			require.NoError(t, err)
		}
		require.Greater(t, scanned, 100, "the scan must reach the packages that check signatures")
		var unexplained []string
		for _, f := range findings {
			benign := false
			for key := range secSigCompareBenign {
				if strings.Contains(f, key) {
					benign = true
				}
			}
			if !benign {
				unexplained = append(unexplained, f)
			}
		}
		assert.Empty(t, unexplained, "use hmac.Equal or subtle.ConstantTimeCompare for secrets and signatures")
	})

	t.Run("SEC-049 the inbound comparison does not depend on where the digests differ", func(t *testing.T) {
		t.Parallel()

		secret := "s"
		body := []byte(`{"a":1}`)
		good := ComputeHMACSHA256(secret, body)
		for pos := range len(good) {
			bad := []byte(good)
			bad[pos] ^= 0x01
			require.Error(t, ValidateSignature("hmac-sha256", secret, body, "sha256="+string(bad)), "a difference at %d is caught", pos)
		}
		assert.NoError(t, ValidateSignature("hmac-sha256", secret, body, "sha256="+good))
	})
}

// secSigSuspect reports whether an expression names a signature or secret
// rather than a literal, a length, or nil.
func secSigSuspect(e ast.Expr) bool {
	switch v := e.(type) {
	case *ast.Ident:
		return v.Name != "nil" && secSigSecretName.MatchString(v.Name)
	case *ast.SelectorExpr:
		return secSigSecretName.MatchString(v.Sel.Name)
	case *ast.CallExpr:
		if id, ok := v.Fun.(*ast.Ident); ok && (id.Name == "len" || id.Name == "string" || id.Name == "make") {
			if id.Name == "string" && len(v.Args) == 1 {
				return secSigSuspect(v.Args[0])
			}
			return false
		}
		if sel, ok := v.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Sum" {
			return true
		}
		return false
	case *ast.ArrayType:
		return false
	}
	return false
}

func secSigName(e ast.Expr) string {
	switch v := e.(type) {
	case *ast.Ident:
		return v.Name
	case *ast.SelectorExpr:
		return secSigName(v.X) + "." + v.Sel.Name
	}
	return "expression"
}
