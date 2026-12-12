package crypto

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTokenHashKinds(t *testing.T) {
	t.Parallel()

	// printf 'strait/token/v1\0<kind>\0strait_abc123' | sha256sum
	vectors := map[TokenKind]string{
		TokenKindAPIKey:       "05de3e2bf7f588e56633d91be893544aebbdbcc1e769060fd9006be7639a9e7b",
		TokenKindDeviceCode:   "51489bf5efe5d1efe5a95c8fb821113b12c411f6f53956d6d8c65a9930d61f75",
		TokenKindApprovalLink: "bc2d3ce76d837a3d14550b5222dcb7bb64a11a7fa495860267d0b5ab58c0ef70",
	}

	t.Run("CRY-028 each kind hashes under its own fixed label", func(t *testing.T) {
		t.Parallel()
		for kind, want := range vectors {
			assert.Equal(t, want, HashToken(kind, "strait_abc123"), string(kind))
		}
	})

	t.Run("CRY-028 one value never matches the stored hash of another kind", func(t *testing.T) {
		t.Parallel()
		value := "0f1e2d3c4b5a69788796a5b4c3d2e1f0"
		seen := map[string]TokenKind{}
		for kind := range vectors {
			digest := HashToken(kind, value)
			other, dup := seen[digest]
			require.False(t, dup, "%s and %s share a hash", kind, other)
			seen[digest] = kind
			assert.NotEqual(t, SHA256Hex([]byte(value)), digest, "no kind uses the unlabeled digest")
		}
	})

	t.Run("CRY-028 API keys use the shared helper", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, vectors[TokenKindAPIKey], HashAPIKey("strait_abc123"))
	})

	t.Run("CRY-028 no file that stores a key or device code hash computes SHA-256 itself", func(t *testing.T) {
		t.Parallel()
		var offenders []string
		for _, dir := range []string{"internal", "cmd"} {
			err := filepath.WalkDir(filepath.Join("..", "..", dir), func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
					strings.HasPrefix(filepath.ToSlash(path), "../../internal/crypto/") {
					return nil
				}
				src, readErr := os.ReadFile(path)
				if readErr != nil {
					return readErr
				}
				text := string(src)
				if !strings.Contains(text, "KeyHash:") && !strings.Contains(text, "hashDeviceCode(") {
					return nil
				}
				file, parseErr := parser.ParseFile(token.NewFileSet(), path, src, parser.ImportsOnly)
				if parseErr != nil {
					return parseErr
				}
				for _, imported := range file.Imports {
					if imported.Path.Value == `"crypto/sha256"` {
						offenders = append(offenders, path)
					}
				}
				return nil
			})
			require.NoError(t, err)
		}
		assert.Empty(t, offenders, "stored token hashes come from crypto.HashToken")
	})
}
