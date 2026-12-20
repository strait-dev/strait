package rest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A handler that answers 5xx has its writes undone, so a repeat starts from the same state. The
// handlers below keep theirs, each for the reason given. A new one needs a reason here, and a test on
// a real database that the writes stand and that a repeat finishes the request.
func TestHandlersThatKeepTheirWritesOnAServerError_ACC227(t *testing.T) {
	t.Parallel()
	kept := map[string]string{
		"handleDeleteWorker": "the signal to disconnect is out, so its Record entry stands when the worker does not answer in time",
		"handleRevokeAPIKey": "a key stays revoked when a step after the revoke fails",
		"handleSendEvents":   "a target that got the event does not get it again from the redelivery",
	}

	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	var found []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, declaration := range file.Decls {
			ast.Inspect(declaration, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				if callee, ok := call.Fun.(*ast.Ident); !ok || callee.Name != "commitRequestTxOnServerError" {
					return true
				}
				caller := name
				if function, ok := declaration.(*ast.FuncDecl); ok {
					caller = function.Name.Name
				}
				found = append(found, caller)
				return true
			})
		}
	}
	slices.Sort(found)
	assert.Equal(t, slices.Sorted(maps.Keys(kept)), slices.Compact(found))
}
