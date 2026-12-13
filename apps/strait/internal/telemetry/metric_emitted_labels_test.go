package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/ast"
	"go/constant"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
)

const (
	modulePathPrefix = "strait/"
	otelMetricPath   = "go.opentelemetry.io/otel/metric"
	attributePath    = "go.opentelemetry.io/otel/attribute"
)

// labelFlow is a flow-insensitive graph of where instruments and attribute keys
// travel. A node is a variable, field, parameter or function result; a fact is
// the instrument or label key that a node starts with.
type labelFlow struct {
	facts map[string]map[string]bool
	edges map[string]map[string]bool
}

type flowSource struct {
	facts []string
	nodes []string
}

type recordSite struct {
	instrument flowSource
	options    flowSource
}

const (
	factMetric = "metric:"
	factLabel  = "label:"
)

func (g *labelFlow) add(node string, source flowSource) {
	if node == "" {
		return
	}
	for _, fact := range source.facts {
		if g.facts[node] == nil {
			g.facts[node] = map[string]bool{}
		}
		g.facts[node][fact] = true
	}
	for _, from := range source.nodes {
		if g.edges[node] == nil {
			g.edges[node] = map[string]bool{}
		}
		g.edges[node][from] = true
	}
}

// resolve returns the facts of the given kind that reach source.
func (g *labelFlow) resolve(source flowSource, kind string) []string {
	found := map[string]bool{}
	collect := func(fact string) {
		if value, ok := strings.CutPrefix(fact, kind); ok {
			found[value] = true
		}
	}
	for _, fact := range source.facts {
		collect(fact)
	}
	seen := map[string]bool{}
	pending := slices.Clone(source.nodes)
	for len(pending) > 0 {
		node := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[node] {
			continue
		}
		seen[node] = true
		for fact := range g.facts[node] {
			collect(fact)
		}
		for next := range g.edges[node] {
			pending = append(pending, next)
		}
	}
	values := make([]string, 0, len(found))
	for value := range found {
		values = append(values, value)
	}
	return values
}

type listedPackage struct {
	ImportPath string
	Dir        string
	Export     string
	GoFiles    []string
}

// listPackages returns the module's packages with their dependencies and the
// export data the type checker reads imports from.
func listPackages(t *testing.T) []listedPackage {
	t.Helper()
	command := exec.CommandContext(t.Context(), "go", "list", "-export", "-deps",
		"-json=ImportPath,Dir,Export,GoFiles", "./internal/...", "./cmd/...")
	command.Dir = moduleRoot(t)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	require.NoError(t, err, stderr.String())

	var packages []listedPackage
	decoder := json.NewDecoder(bytes.NewReader(out))
	for {
		var p listedPackage
		err := decoder.Decode(&p) //nolint:musttag // go list -json writes the Go field names
		if errors.Is(err, io.EOF) {
			return packages
		}
		require.NoError(t, err)
		packages = append(packages, p)
	}
}

// emittedMetricLabels maps each exported metric family to the label names the
// server code can put on it.
func emittedMetricLabels(t *testing.T, declared []declaredInstrument) map[string]map[string]bool {
	t.Helper()

	packages := listPackages(t)
	exports := make(map[string]string, len(packages))
	for _, p := range packages {
		exports[p.ImportPath] = p.Export
	}
	files := token.NewFileSet()
	imports := importer.ForCompiler(files, "gc", func(path string) (io.ReadCloser, error) {
		return os.Open(exports[path])
	})

	flow := &labelFlow{facts: map[string]map[string]bool{}, edges: map[string]map[string]bool{}}
	var sites []recordSite
	for _, p := range packages {
		if !strings.HasPrefix(p.ImportPath, modulePathPrefix) {
			continue
		}
		var syntax []*ast.File
		for _, name := range p.GoFiles {
			file, err := parser.ParseFile(files, filepath.Join(p.Dir, name), nil, 0)
			require.NoError(t, err)
			syntax = append(syntax, file)
		}
		info := &types.Info{
			Types:      map[ast.Expr]types.TypeAndValue{},
			Defs:       map[*ast.Ident]types.Object{},
			Uses:       map[*ast.Ident]types.Object{},
			Selections: map[*ast.SelectorExpr]*types.Selection{},
		}
		config := types.Config{Importer: imports}
		_, err := config.Check(p.ImportPath, files, syntax, info)
		require.NoError(t, err, p.ImportPath)

		walker := &flowWalker{files: files, info: info, flow: flow, sites: &sites}
		for _, file := range syntax {
			// The guard forwards every instrument and option, which would join
			// all of them into one node.
			if filepath.Base(files.Position(file.Pos()).Filename) != "metricguard.go" {
				walker.walk(file)
			}
		}
	}

	exportedNames := make(map[string]string, len(declared))
	for _, instrument := range declared {
		exportedNames[instrument.name] = instrument.exportedName()
	}
	labels := make(map[string]map[string]bool, len(declared))
	for _, site := range sites {
		keys := flow.resolve(site.options, factLabel)
		for _, name := range flow.resolve(site.instrument, factMetric) {
			family := exportedNames[name]
			if labels[family] == nil {
				labels[family] = map[string]bool{}
			}
			for _, key := range keys {
				if !slices.Contains(metricDeniedAttributeKeys, attribute.Key(key)) {
					labels[family][strings.ReplaceAll(key, ".", "_")] = true
				}
			}
		}
	}
	return labels
}

type flowWalker struct {
	files *token.FileSet
	info  *types.Info
	flow  *labelFlow
	sites *[]recordSite
}

// node names obj the same way from the package that declares it and from the
// packages that import it.
func (w *flowWalker) node(obj types.Object) string {
	switch o := obj.(type) {
	case *types.Func:
		if o.Pkg() == nil || !strings.HasPrefix(o.Pkg().Path(), modulePathPrefix) {
			return ""
		}
		return "func " + o.Origin().FullName()
	case *types.Var:
		if o.Pkg() == nil || !strings.HasPrefix(o.Pkg().Path(), modulePathPrefix) {
			return ""
		}
		if o.Parent() == o.Pkg().Scope() {
			return "var " + o.Pkg().Path() + "." + o.Name()
		}
		return "local " + w.files.Position(o.Pos()).String() + " " + o.Name()
	}
	return ""
}

// fieldNode names a struct field by its owner type, which is the same for every
// package that reads it.
func fieldNode(owner types.Type, field string) string {
	if pointer, ok := owner.Underlying().(*types.Pointer); ok {
		owner = pointer.Elem()
	}
	return "field " + types.TypeString(types.Unalias(owner), nil) + "." + field
}

func (w *flowWalker) target(expr ast.Expr) string {
	switch e := ast.Unparen(expr).(type) {
	case *ast.Ident:
		if obj := w.info.Defs[e]; obj != nil {
			return w.node(obj)
		}
		return w.node(w.info.Uses[e])
	case *ast.SelectorExpr:
		if selection := w.info.Selections[e]; selection != nil {
			return fieldNode(selection.Recv(), e.Sel.Name)
		}
		return w.node(w.info.Uses[e.Sel])
	case *ast.IndexExpr:
		return w.target(e.X)
	case *ast.StarExpr:
		return w.target(e.X)
	}
	return ""
}

// source returns the instruments, label keys and nodes the value of expr is
// built from.
func (w *flowWalker) source(exprs ...ast.Expr) flowSource {
	var source flowSource
	visit := func(node ast.Node) bool {
		if expr, ok := node.(ast.Expr); ok {
			if key, ok := w.attributeKey(expr); ok {
				source.facts = append(source.facts, factLabel+key)
				return false
			}
		}
		switch n := node.(type) {
		case *ast.CompositeLit:
			// Struct values flow into their fields, not into the struct.
			if t := w.info.TypeOf(n); t != nil {
				if _, isStruct := t.Underlying().(*types.Struct); isStruct && !isAttributeKeyValue(t) {
					return false
				}
			}
		case *ast.CallExpr:
			if name, ok := instrumentName(n); ok {
				source.facts = append(source.facts, factMetric+name)
				return false
			}
		case *ast.SelectorExpr:
			if selection := w.info.Selections[n]; selection != nil {
				if selection.Kind() == types.FieldVal {
					source.nodes = append(source.nodes, fieldNode(selection.Recv(), n.Sel.Name))
					return false
				}
				if name := w.node(selection.Obj()); name != "" {
					source.nodes = append(source.nodes, name)
					return false
				}
				return true
			}
		case *ast.Ident:
			if name := w.node(w.info.Uses[n]); name != "" {
				source.nodes = append(source.nodes, name)
			}
		}
		return true
	}
	for _, expr := range exprs {
		ast.Inspect(expr, visit)
	}
	return source
}

func isAttributeKeyValue(t types.Type) bool {
	return types.TypeString(types.Unalias(t), nil) == attributePath+".KeyValue"
}

// attributeKey returns the key of attribute.String(key, value) and its
// siblings, and of a constant attribute.Key.
func (w *flowWalker) attributeKey(expr ast.Expr) (string, bool) {
	if value := w.info.Types[expr]; value.Value != nil && value.Type != nil &&
		types.TypeString(value.Type, nil) == attributePath+".Key" {
		return constant.StringVal(value.Value), true
	}
	call, ok := expr.(*ast.CallExpr)
	if !ok || len(call.Args) != 2 {
		return "", false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	function, ok := w.info.Uses[selector.Sel].(*types.Func)
	if !ok || function.Pkg() == nil || function.Pkg().Path() != attributePath {
		return "", false
	}
	value := w.info.Types[call.Args[0]].Value
	if value == nil || value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(value), true
}

func instrumentName(call *ast.CallExpr) (string, bool) {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !instrumentConstructorRE.MatchString(selector.Sel.Name) || len(call.Args) == 0 {
		return "", false
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok {
		return "", false
	}
	name, err := strconv.Unquote(literal.Value)
	return name, err == nil
}

func (w *flowWalker) walk(file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.AssignStmt:
			w.assign(n.Lhs, n.Rhs)
		case *ast.ValueSpec:
			names := make([]ast.Expr, len(n.Names))
			for i, name := range n.Names {
				names[i] = name
			}
			w.assign(names, n.Values)
		case *ast.RangeStmt:
			if n.Value != nil {
				w.flow.add(w.target(n.Value), w.source(n.X))
			}
		case *ast.CompositeLit:
			w.fields(n)
		case *ast.FuncDecl:
			w.returns(n)
		case *ast.CallExpr:
			w.arguments(n)
			w.record(n)
		}
		return true
	})
}

func (w *flowWalker) assign(left, right []ast.Expr) {
	if len(right) == 0 {
		return
	}
	for i, target := range left {
		if len(left) == len(right) {
			w.flow.add(w.target(target), w.source(right[i]))
			continue
		}
		w.flow.add(w.target(target), w.source(right...))
	}
}

func (w *flowWalker) fields(literal *ast.CompositeLit) {
	owner := w.info.TypeOf(literal)
	if owner == nil {
		return
	}
	if _, ok := owner.Underlying().(*types.Struct); !ok {
		return
	}
	for _, element := range literal.Elts {
		pair, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := pair.Key.(*ast.Ident); ok {
			w.flow.add(fieldNode(owner, key.Name), w.source(pair.Value))
		}
	}
}

func (w *flowWalker) returns(function *ast.FuncDecl) {
	obj := w.info.Defs[function.Name]
	if obj == nil || function.Body == nil {
		return
	}
	name := w.node(obj)
	if declared, ok := obj.(*types.Func); ok {
		params := declared.Signature().Params()
		for i := range params.Len() {
			w.flow.add(w.node(params.At(i)), flowSource{nodes: []string{parameterNode(declared, i)}})
		}
	}
	if results := function.Type.Results; results != nil {
		for _, field := range results.List {
			for _, result := range field.Names {
				w.flow.add(name, w.source(result))
				if def := w.info.Defs[result]; def != nil {
					w.flow.add(name, flowSource{nodes: []string{w.node(def)}})
				}
			}
		}
	}
	ast.Inspect(function.Body, func(node ast.Node) bool {
		if _, ok := node.(*ast.FuncLit); ok {
			return false
		}
		if statement, ok := node.(*ast.ReturnStmt); ok {
			w.flow.add(name, w.source(statement.Results...))
		}
		return true
	})
}

// arguments flows each argument of a call into the module's own parameters.
func (w *flowWalker) arguments(call *ast.CallExpr) {
	var ident *ast.Ident
	switch fun := ast.Unparen(call.Fun).(type) {
	case *ast.Ident:
		ident = fun
	case *ast.SelectorExpr:
		ident = fun.Sel
	default:
		return
	}
	function, ok := w.info.Uses[ident].(*types.Func)
	// Parameters of another package's function are only reachable through its
	// export data, which has no usable positions to name them by.
	if !ok || w.node(function) == "" {
		return
	}
	signature := function.Origin().Signature()
	for i, argument := range call.Args {
		index := min(i, signature.Params().Len()-1)
		if index < 0 {
			return
		}
		w.flow.add(parameterNode(function, index), w.source(argument))
	}
}

func parameterNode(function *types.Func, index int) string {
	return "param " + function.Origin().FullName() + " " + strconv.Itoa(index)
}

// record notes the calls that put a value on an instrument.
func (w *flowWalker) record(call *ast.CallExpr) {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	function, ok := w.info.Uses[selector.Sel].(*types.Func)
	if !ok || function.Pkg() == nil || function.Pkg().Path() != otelMetricPath || len(call.Args) < 1 {
		return
	}
	switch selector.Sel.Name {
	case "Add", "Record":
		if len(call.Args) >= 2 {
			*w.sites = append(*w.sites, recordSite{instrument: w.source(selector.X), options: w.source(call.Args[2:]...)})
		}
	case "ObserveInt64", "ObserveFloat64":
		*w.sites = append(*w.sites, recordSite{instrument: w.source(call.Args[0]), options: w.source(call.Args[1:]...)})
	}
}
