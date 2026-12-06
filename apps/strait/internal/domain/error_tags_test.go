package domain

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// untaggedDomainErrors are the errors of the run status model, which carry no
// tag. The list only shrinks: a new error type in this package needs a tag.
var untaggedDomainErrors = []string{
	"ConfigError", "EndpointError", "FieldError", "TransitionError", "UnknownStatusError",
}

type declaredMethod struct {
	dir      string
	receiver string
	name     string
	body     *ast.BlockStmt
	position string
}

// moduleErrorMethods parses every non-test Go file of the module and returns
// its Error and ErrorTag methods.
func moduleErrorMethods(t *testing.T) []declaredMethod {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(root, "go.mod"))

	var methods []declaredMethod
	files := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := entry.Name()
		if entry.IsDir() {
			skip := name == "testdata" || name == "vendor" || name == "node_modules" ||
				strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
			if path != root && skip {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		dir, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			function, ok := decl.(*ast.FuncDecl)
			if !ok || function.Recv == nil {
				continue
			}
			if function.Name.Name != "Error" && function.Name.Name != "ErrorTag" {
				continue
			}
			methods = append(methods, declaredMethod{
				dir:      filepath.ToSlash(dir),
				receiver: receiverName(function.Recv.List[0].Type),
				name:     function.Name.Name,
				body:     function.Body,
				position: files.Position(function.Pos()).String(),
			})
		}
		return nil
	})
	require.NoError(t, err)
	return methods
}

func receiverName(expr ast.Expr) string {
	switch typed := expr.(type) {
	case *ast.StarExpr:
		return receiverName(typed.X)
	case *ast.IndexExpr:
		return receiverName(typed.X)
	case *ast.IndexListExpr:
		return receiverName(typed.X)
	case *ast.Ident:
		return typed.Name
	default:
		return ""
	}
}

func literalReturn(body *ast.BlockStmt) (string, bool) {
	if body == nil || len(body.List) != 1 {
		return "", false
	}
	returned, ok := body.List[0].(*ast.ReturnStmt)
	if !ok || len(returned.Results) != 1 {
		return "", false
	}
	literal, ok := returned.Results[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return "", false
	}
	text, err := strconv.Unquote(literal.Value)
	return text, err == nil
}

func TestDOM086_ErrorTagsAreUnique(t *testing.T) {
	t.Parallel()
	methods := moduleErrorMethods(t)

	tags := map[string]string{}
	var domainTags []string
	tagged := map[string]bool{}
	for _, method := range methods {
		if method.name != "ErrorTag" {
			continue
		}
		tag, ok := literalReturn(method.body)
		require.True(t, ok, "%s: ErrorTag must return one string literal", method.position)
		require.NotEmpty(t, tag, method.position)
		other, taken := tags[tag]
		assert.False(t, taken, "tag %q is declared at %s and %s", tag, other, method.position)
		tags[tag] = method.position
		if method.dir == "internal/domain" {
			domainTags = append(domainTags, tag)
			tagged[method.receiver] = true
		}
	}

	t.Run("DOM-086 every domain error type is tagged", func(t *testing.T) {
		t.Parallel()
		var untagged []string
		for _, method := range methods {
			if method.name == "Error" && method.dir == "internal/domain" && !tagged[method.receiver] {
				untagged = append(untagged, method.receiver)
			}
		}
		slices.Sort(untagged)
		assert.Equal(t, untaggedDomainErrors, untagged)
	})

	t.Run("DOM-086 every domain tag can be decoded", func(t *testing.T) {
		t.Parallel()
		registered := make([]string, 0, len(taggedErrors))
		for _, newError := range taggedErrors {
			registered = append(registered, newError().ErrorTag())
		}
		assert.ElementsMatch(t, domainTags, registered)
	})
}
