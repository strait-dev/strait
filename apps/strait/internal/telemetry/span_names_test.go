package telemetry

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

// spanNamesGivenByCaller are the functions that start a span with a name from their caller, by file and the text of the
// name, with the names they get. The test reads those names where a caller writes them.
var spanNamesGivenByCaller = map[string][]string{
	"internal/store/pipeline_batch_reads.go spanName": {"store.GetPipelineRunsByIDs", "store.GetPipelineRunsByIDsScoped"},
	"internal/scheduler/run_trace.go name":            {"cron.FireJob", "batch.FlushRun", "debounce.FireRun"},
	"internal/telemetry/span_end.go name":             nil, // Each caller of StartSpan is checked.
	"internal/workers/spans.go workerMessageSpans":    nil, // TestOBS043 of the workers package walks the map.
}

// spanAttributesGivenByCaller are the files where a span gets a list of attributes made elsewhere. Every attribute of
// the package counts as one of a span there.
var spanAttributesGivenByCaller = []string{
	"internal/rest/analytics_range.go", "internal/workflows/spans.go", "internal/workers/spans.go",
}

// sourceFile is one Go file of the server that is no test.
type sourceFile struct {
	path string
	file *ast.File
	// constants are the string constants of its package.
	constants map[string]string
}

func serverSources(t *testing.T) []sourceFile {
	t.Helper()
	root := filepath.Join("..", "..")
	var files []sourceFile
	packages := map[string]map[string]string{}
	fset := token.NewFileSet()
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
				strings.Contains(path, "testdata") || strings.Contains(path, "testutil") {
				return err
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			pkg := filepath.Dir(path)
			if packages[pkg] == nil {
				packages[pkg] = map[string]string{}
			}
			addStringConstants(file, packages[pkg])
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			files = append(files, sourceFile{path: filepath.ToSlash(rel), file: file, constants: packages[pkg]})
			return nil
		})
		require.NoError(t, err)
	}
	require.Greater(t, len(files), 500, "the scan must reach the server's source")
	return files
}

func addStringConstants(file *ast.File, constants map[string]string) {
	for _, decl := range file.Decls {
		general, ok := decl.(*ast.GenDecl)
		if !ok || general.Tok != token.CONST {
			continue
		}
		for _, spec := range general.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok || len(value.Values) != len(value.Names) {
				continue
			}
			for i, name := range value.Names {
				if text, ok := literalText(value.Values[i]); ok {
					constants[name.Name] = text
				}
			}
		}
	}
}

func literalText(expr ast.Expr) (string, bool) {
	literal, ok := expr.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return "", false
	}
	text, err := strconv.Unquote(literal.Value)
	return text, err == nil
}

// calls visits every call of a method or a function of a package, as receiver.name(args).
func (f sourceFile) calls(visit func(receiver, name string, call *ast.CallExpr)) {
	ast.Inspect(f.file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		receiver := ""
		switch x := selector.X.(type) {
		case *ast.Ident:
			receiver = x.Name
		case *ast.CallExpr:
			if inner, ok := x.Fun.(*ast.SelectorExpr); ok {
				receiver = inner.Sel.Name + "()"
			}
		}
		visit(receiver, selector.Sel.Name, call)
		return true
	})
}

// text is the value of an expression that is a string, a constant of the package or a constant of this package.
func (f sourceFile) text(expr ast.Expr, table map[string]string) (string, bool) {
	if text, ok := literalText(expr); ok {
		return text, true
	}
	switch x := expr.(type) {
	case *ast.Ident:
		text, ok := f.constants[x.Name]
		return text, ok
	case *ast.SelectorExpr:
		if pkg, ok := x.X.(*ast.Ident); ok && pkg.Name == "telemetry" {
			text, ok := table[x.Sel.Name]
			return text, ok
		}
	}
	return "", false
}

func telemetryConstants(files []sourceFile) map[string]string {
	for _, f := range files {
		if f.path == "internal/telemetry/span_table.go" {
			return f.constants
		}
	}
	return nil
}

// TestOBS015_EverySpanNameIsInTheTable reads every place in the server that starts a span.
func TestOBS015_EverySpanNameIsInTheTable(t *testing.T) {
	t.Parallel()

	files := serverSources(t)
	table := telemetryConstants(files)
	started := map[string]bool{}
	checked := 0
	for _, f := range files {
		f.calls(func(receiver, method string, call *ast.CallExpr) {
			if (method != "Start" || receiver != "Tracer()") && method != "StartSpan" || len(call.Args) < 2 {
				return
			}
			checked++
			arg := call.Args[1]
			if name, ok := f.text(arg, table); ok {
				started[name] = true
				assert.True(t, KnownSpanName(name), "%s starts a span named %q, which is not in internal/telemetry/span_table.go", f.path, name)
				return
			}
			if f.startsAPISpan(arg) {
				return
			}
			key := f.path + " " + expressionName(arg)
			names, ok := spanNamesGivenByCaller[key]
			assert.True(t, ok, "%s starts a span with a name this test cannot read: %s", f.path, key)
			for _, name := range names {
				started[name] = true
				assert.True(t, KnownSpanName(name), name)
			}
		})
		// A map or a field may hold the name.
		ast.Inspect(f.file, func(node ast.Node) bool {
			if selector, ok := node.(*ast.SelectorExpr); ok {
				if name, ok := f.text(selector, table); ok {
					started[name] = true
				}
			}
			return true
		})
	}
	require.Greater(t, checked, 800, "the scan must find the spans of the server")
	assert.False(t, KnownSpanName("store."))
	assert.False(t, KnownSpanName("api."))
	assert.False(t, KnownSpanName("made.up"))
	for _, name := range []string{
		SpanExecutorExecute, SpanDispatchHTTP, SpanWorkflowCall, SpanWorkflowStep, SpanNotificationSend,
		SpanWorkerConnect, SpanWorkerTaskResult, SpanWorkerAck, SpanWorkerStepSave, SpanWorkerTokenRefresh,
		SpanWorkerDrain,
	} {
		assert.True(t, started[name], "no code starts the span %s of the table", name)
	}
}

// startsAPISpan reports whether the name is one of a handler of the API: "api." and the name of the operation.
func (f sourceFile) startsAPISpan(arg ast.Expr) bool {
	if !strings.HasPrefix(f.path, "internal/rest/") {
		return false
	}
	if sum, ok := arg.(*ast.BinaryExpr); ok {
		prefix, _ := literalText(sum.X)
		return prefix == "api."
	}
	return expressionName(arg) == "change"
}

// expressionName is the first identifier of an expression.
func expressionName(expr ast.Expr) string {
	switch x := expr.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return expressionName(x.X)
	case *ast.IndexExpr:
		return expressionName(x.X)
	}
	return ""
}

// TestOBS015_EverySpanAttributeIsInTheTable reads every attribute the server puts on a span or a span event.
func TestOBS015_EverySpanAttributeIsInTheTable(t *testing.T) {
	t.Parallel()

	files := serverSources(t)
	table := telemetryConstants(files)
	checked := 0
	check := func(f sourceFile, arg ast.Expr) {
		call, ok := arg.(*ast.CallExpr)
		if !ok {
			assert.Contains(t, spanAttributesGivenByCaller, f.path, "%s gives a span a list this test cannot read", f.path)
			return
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			assert.Contains(t, spanAttributesGivenByCaller, f.path, "%s gives a span a list this test cannot read", f.path)
			return
		}
		if key, ok := selector.X.(*ast.Ident); ok && strings.HasPrefix(key.Name, "TenantAttr") {
			return
		}
		key, ok := f.text(call.Args[0], table)
		if !assert.True(t, ok, "%s: the key of a span attribute is no constant", f.path) {
			return
		}
		checked++
		_, listed := LookupSpanKey(key)
		assert.True(t, listed, "%s puts the attribute %q on a span, which is not in internal/telemetry/span_table.go", f.path, key)
	}
	for _, f := range files {
		listed := slices.Contains(spanAttributesGivenByCaller, f.path)
		f.calls(func(receiver, method string, call *ast.CallExpr) {
			switch {
			case method == "SetAttributes", method == "WithAttributes" && (receiver == "trace" || receiver == "oteltrace"):
				for _, arg := range call.Args {
					if !call.Ellipsis.IsValid() {
						check(f, arg)
					} else if !listed {
						check(f, arg)
					}
				}
			case listed && receiver == "attribute" && len(call.Args) == 2:
				check(f, call)
			}
		})
	}
	require.Greater(t, checked, 60, "the scan must find the attributes of spans")
	for _, key := range []attributeKeyPair{{string(TenantAttrProjectID), SpanKeyProjectID}, {string(TenantAttrEnvironmentID), SpanKeyEnvironmentID}} {
		attr, ok := LookupSpanKey(key.code)
		require.True(t, ok, key.code)
		assert.Equal(t, key.exported, attr.Name)
	}
}

type attributeKeyPair struct{ code, exported string }
