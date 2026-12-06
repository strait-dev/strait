package crypto

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var keyHashFuncName = regexp.MustCompile(`(?i)(hash.*api_?key|api_?key.*hash|^hashkey$)`)

func TestOneCanonicalKeyHash(t *testing.T) {
	t.Parallel()

	t.Run("CRY-026 no function outside crypto hashes an API key with SHA-256 itself", func(t *testing.T) {
		t.Parallel()
		root := filepath.Join("..", "..")
		var offenders []string
		for _, dir := range []string{"internal", "cmd"} {
			walkErr := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
					return nil
				}
				if strings.HasPrefix(filepath.ToSlash(path), "../../internal/crypto/") {
					return nil
				}
				src, readErr := os.ReadFile(path)
				if readErr != nil {
					return readErr
				}
				file, parseErr := parser.ParseFile(token.NewFileSet(), path, src, 0)
				if parseErr != nil {
					return parseErr
				}
				for _, decl := range file.Decls {
					fn, ok := decl.(*ast.FuncDecl)
					if !ok || fn.Body == nil || !keyHashFuncName.MatchString(fn.Name.Name) {
						continue
					}
					ast.Inspect(fn.Body, func(n ast.Node) bool {
						sel, ok := n.(*ast.SelectorExpr)
						if !ok {
							return true
						}
						if id, ok := sel.X.(*ast.Ident); ok && id.Name == "sha256" {
							offenders = append(offenders, path+": "+fn.Name.Name)
						}
						return true
					})
				}
				return nil
			})
			require.NoError(t, walkErr)
		}
		assert.Empty(t, offenders, "key hashing must call crypto.HashAPIKey")
	})

	t.Run("CRY-026 the one hash function gives one value for one key", func(t *testing.T) {
		t.Parallel()
		key := "strait_0123456789abcdef"
		assert.Equal(t, HashAPIKey(key), HashToken(TokenKindAPIKey, key))
		assert.Equal(t, HashAPIKey(key), HashAPIKey("strait_0123456789abcdef"))
	})
}

func TestHashAPIKeyEdgeInputs(t *testing.T) {
	t.Parallel()

	isLowerHex64 := regexp.MustCompile(`^[0-9a-f]{64}$`)
	for name, key := range map[string]string{
		"empty":     "",
		"null byte": "strait_\x00abc",
		"10 KB":     strings.Repeat("k", 10*1024),
		"unicode":   "strait_日本語🔑",
		"non-utf8":  "strait_\xff\xfe",
	} {
		t.Run("CRY-027 "+name+" hashes to 64 lower-case hex characters", func(t *testing.T) {
			t.Parallel()
			got := HashAPIKey(key)
			assert.Regexp(t, isLowerHex64, got)
			assert.Equal(t, got, HashAPIKey(key), "stable")
		})
	}

	t.Run("CRY-027 the hash of a known key equals a vector computed outside this code", func(t *testing.T) {
		t.Parallel()
		// printf 'strait/token/v1\0api_key\0strait_abc123' | sha256sum
		assert.Equal(t, "05de3e2bf7f588e56633d91be893544aebbdbcc1e769060fd9006be7639a9e7b", HashAPIKey("strait_abc123"))
	})
}
