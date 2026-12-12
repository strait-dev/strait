package config

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// envReaderAllowed lists the directories of apps/strait that may read the
// process environment. Everything else gets its settings from Config, which
// validates and redacts them. The harness packages read test knobs only.
//
// internal/api/grpc/replica_id.go reads HOSTNAME for the replica id; the read
// moves into Config when the gRPC worker plane is reworked, and this entry goes.
var envReaderAllowed = []string{
	"internal/api/grpc/replica_id.go",
	"internal/config/",
	"cmd/",
	"internal/crash/",
	"internal/crashpoint/",
	"internal/loadtest/",
	"internal/testutil/",
	"test/",
}

func TestCFG042OnlyConfigReadsTheEnvironment(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	var offenders []string
	scanned := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if name := d.Name(); name == "node_modules" || name == "testdata" || name == ".git" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		require.NoError(t, err)
		rel = filepath.ToSlash(rel)
		if slices.ContainsFunc(envReaderAllowed, func(prefix string) bool { return strings.HasPrefix(rel, prefix) }) {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, err)
		scanned++
		ast.Inspect(file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if ok && pkg.Name == "os" && (sel.Sel.Name == "Getenv" || sel.Sel.Name == "LookupEnv" || sel.Sel.Name == "Environ" || sel.Sel.Name == "ExpandEnv") {
				offenders = append(offenders, rel+": os."+sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, scanned, 100, "the scan must see the application packages")
	assert.Empty(t, offenders, "read settings through internal/config, not the environment")
}
