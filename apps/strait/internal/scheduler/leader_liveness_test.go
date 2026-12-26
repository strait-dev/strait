package scheduler

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serverFiles parses the non-test Go files of internal and cmd, by their path in
// the module.
func serverFiles(t *testing.T) map[string]*ast.File {
	t.Helper()
	root := filepath.Join("..", "..")
	files := make(map[string]*ast.File)
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			name, err := filepath.Rel(root, path)
			files[filepath.ToSlash(name)] = file
			return err
		})
		require.NoError(t, err)
	}
	return files
}

// lockConstants returns the constants of a file that are named as a lock's id.
func lockConstants(t *testing.T, path string, file *ast.File) map[string]int64 {
	t.Helper()
	found := make(map[string]int64)
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.CONST {
			continue
		}
		for _, spec := range group.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range value.Names {
				if !strings.HasSuffix(name.Name, "LockID") {
					continue
				}
				require.Less(t, i, len(value.Values), "%s: %s has no value of its own", path, name.Name)
				literal, ok := value.Values[i].(*ast.BasicLit)
				require.True(t, ok, "%s: %s is not a literal", path, name.Name)
				id, err := strconv.ParseInt(literal.Value, 0, 64)
				require.NoError(t, err, "%s: %s", path, name.Name)
				found[name.Name] = id
			}
		}
	}
	return found
}

// locksTaken returns the expressions a file names a session lock with: the LockID of
// a Job and the lock argument of the calls that take one.
func locksTaken(file *ast.File) []ast.Expr {
	argument := map[string]int{"RunAsLeader": 2, "runWithOptionalAdvisoryLock": 2, "RunWithAdvisoryLock": 1, "TryAdvisoryLock": 1}
	var taken []ast.Expr
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.KeyValueExpr:
			if key, ok := node.Key.(*ast.Ident); ok && key.Name == "LockID" {
				taken = append(taken, node.Value)
			}
		case *ast.CallExpr:
			name := ""
			switch fn := node.Fun.(type) {
			case *ast.Ident:
				name = fn.Name
			case *ast.SelectorExpr:
				name = fn.Sel.Name
			}
			if i, ok := argument[name]; ok && i < len(node.Args) {
				taken = append(taken, node.Args[i])
			}
		}
		return true
	})
	return taken
}

// A loop that takes a session lock has to be in the registry, because the failover
// tests, the mode table and the gap metric read it there. Every constant named as a
// lock id must be the id of a singleton, and every lock the code takes must be such a
// constant.
func TestTRIG034_EveryLeaderLockIsInTheLivenessTable(t *testing.T) {
	t.Parallel()
	registered := lo.KeyBy(Singletons(), func(s Singleton) int64 { return s.LockID })

	constants := make(map[string]int64)
	files := serverFiles(t)
	for path, file := range files {
		for name, id := range lockConstants(t, path, file) {
			assert.Contains(t, registered, id, "%s: %s is not the lock of a singleton: add its loop to Singletons", path, name)
			constants[name] = id
		}
	}
	require.Contains(t, constants, "OutboxRelayLockID")
	require.Contains(t, constants, "TimerLeaderLockID")
	require.Contains(t, constants, "DueRunLeaderLockID")

	// These hand on a lock that a caller or a table names.
	handsOn := map[string]bool{
		"internal/scheduler/advisory_lock.go": true,
		"internal/scheduler/singletons.go":    true,
		"internal/scheduler/job.go":           true,
	}
	taken := 0
	for path, file := range files {
		if handsOn[path] {
			continue
		}
		for _, lock := range locksTaken(file) {
			taken++
			name := ""
			switch expr := lock.(type) {
			case *ast.Ident:
				name = expr.Name
			case *ast.SelectorExpr:
				name = expr.Sel.Name
			}
			// Retention takes one lock for each of its jobs.
			if path == "internal/scheduler/retention.go" && name == "lockID" {
				for _, job := range (&Retention{}).jobs() {
					assert.Contains(t, registered, job.lockID, "retention job %s", job.name)
				}
				continue
			}
			assert.Contains(t, constants, name, "%s takes a session lock that is not a constant of the registry", path)
		}
	}
	assert.Greater(t, taken, 15)
}
