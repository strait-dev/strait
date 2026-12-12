package docscheck

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Index holds the names a document may refer to: what the Go code under one
// directory declares and uses, and the file and alert names of the repository
// around it.
type Index struct {
	names    map[string]bool            // every declared name, members included
	packages map[string]map[string]bool // package name to package-level names
	members  map[string]map[string]bool // type name to fields and methods
	embedded map[string][]string        // type name to embedded type names
	imported map[string]bool            // "pkg.Name" selectors on imports
	used     map[string]bool            // selected names and literal keys
	outside  map[string]bool            // repository file names and alert names
}

// NewIndex parses every Go file under moduleDir, whatever its build tags, and
// records the file names and Prometheus alert names under repoDir.
func NewIndex(moduleDir, repoDir string) (*Index, error) {
	idx := &Index{
		names:    map[string]bool{},
		packages: map[string]map[string]bool{},
		members:  map[string]map[string]bool{},
		embedded: map[string][]string{},
		imported: map[string]bool{},
		used:     map[string]bool{},
		outside:  map[string]bool{},
	}
	fset := token.NewFileSet()
	err := walkFiles(moduleDir, func(path string) error {
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		idx.add(file)
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = walkFiles(repoDir, func(path string) error {
		idx.outside[filepath.Base(path)] = true
		if ext := filepath.Ext(path); ext != ".yaml" && ext != ".yml" {
			return nil
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		for _, m := range alertName.FindAllStringSubmatch(string(body), -1) {
			idx.outside[m[1]] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return idx, nil
}

var alertName = regexp.MustCompile(`(?m)^\s*-\s*alert:\s*(\w+)`)

// walkFiles calls fn for every regular file under root, skipping the directories
// the go tool ignores and installed dependencies. Symlinked directories are not
// followed, which keeps a linked planning folder out.
func walkFiles(root string, fn func(path string) error) error {
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path != root && (ignoredDir(d.Name()) || d.Name() == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		return fn(path)
	})
	if err != nil {
		return fmt.Errorf("walk %s: %w", root, err)
	}
	return nil
}

// CheckSymbols returns one message for every code span in content that reads as
// a Go name and that the index cannot find. An empty result means every name
// exists.
func (idx *Index) CheckSymbols(content string) []string {
	var problems []string
	for _, m := range codeSpan.FindAllStringSubmatch(prose(content), -1) {
		span := m[1]
		parts := symbolSpan.FindStringSubmatch(span)
		if len(parts) == 0 || !namesGo(parts[1]) || idx.outside[parts[1]] {
			continue
		}
		chain, wildcard := parts[1], parts[2] == "*"
		if wildcard && idx.hasPrefix(chain) || !wildcard && idx.has(chain) {
			continue
		}
		if msg := fmt.Sprintf("names %#q, which is not in the code", span); !slices.Contains(problems, msg) {
			problems = append(problems, msg)
		}
	}
	return problems
}

//nolint:cyclop,gocognit,gocyclo // one case per declaration kind
func (idx *Index) add(file *ast.File) {
	pkg := strings.TrimSuffix(file.Name.Name, "_test")
	if idx.packages[pkg] == nil {
		idx.packages[pkg] = map[string]bool{}
	}
	declare := func(name string) {
		idx.packages[pkg][name] = true
		idx.names[name] = true
	}
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				declare(d.Name.Name)
				continue
			}
			idx.member(typeName(d.Recv.List[0].Type), d.Name.Name)
			idx.packages[pkg][d.Name.Name] = true
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					declare(s.Name.Name)
					idx.addFields(pkg, s.Name.Name, s.Type)
				case *ast.ValueSpec:
					for _, name := range s.Names {
						declare(name.Name)
					}
				}
			}
		}
	}

	aliases := importNames(file)
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			idx.used[node.Sel.Name] = true
			if x, ok := node.X.(*ast.Ident); ok && aliases[x.Name] {
				idx.imported[x.Name+"."+node.Sel.Name] = true
			}
		case *ast.KeyValueExpr:
			if key, ok := node.Key.(*ast.Ident); ok {
				idx.used[key.Name] = true
			}
		}
		return true
	})
}

func (idx *Index) member(typ, name string) {
	if idx.members[typ] == nil {
		idx.members[typ] = map[string]bool{}
	}
	idx.members[typ][name] = true
	idx.names[name] = true
}

// typeName returns the bare name of a type expression, without package,
// pointer or type parameters.
func typeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		return typeName(t.X)
	case *ast.SelectorExpr:
		return t.Sel.Name
	case *ast.IndexExpr:
		return typeName(t.X)
	case *ast.IndexListExpr:
		return typeName(t.X)
	default:
		return ""
	}
}

var majorSuffix = regexp.MustCompile(`^v\d+$`)

// importNames returns the names a file's imports go by.
func importNames(file *ast.File) map[string]bool {
	names := map[string]bool{}
	for _, spec := range file.Imports {
		if spec.Name != nil {
			names[spec.Name.Name] = true
			continue
		}
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		parts := strings.Split(path, "/")
		name := parts[len(parts)-1]
		if majorSuffix.MatchString(name) && len(parts) > 1 {
			name = parts[len(parts)-2]
		}
		// go-redis imports as redis, yaml.v3 as yaml.
		for _, word := range strings.FieldsFunc(name, func(r rune) bool { return r == '-' || r == '.' }) {
			names[word] = true
		}
	}
	return names
}

var (
	codeSpan = regexp.MustCompile("`([^`]+)`")
	// symbolSpan matches a span that starts with a Go name: an optional pointer,
	// a dotted chain, then nothing, a wildcard, or a call, literal or type
	// argument list. Headers, paths, commands and SQL do not match.
	symbolSpan = regexp.MustCompile(`^[*&]?([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)(\*?)(?:[({\[].*)?$`)
	mdLink     = regexp.MustCompile(`!?\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)`)
)

// prose returns content without its fenced code blocks, as one line, so that a
// code span or a link wrapped across lines is still read.
func prose(content string) string {
	var out []string
	var fence string
	for line := range strings.Lines(content) {
		trimmed := strings.TrimSpace(line)
		if marker := fenceMarker(trimmed); marker != "" {
			switch {
			case fence == "":
				fence = marker
			case strings.HasPrefix(trimmed, fence) && strings.TrimLeft(trimmed, fence[:1]) == "":
				fence = ""
			}
			continue
		}
		if fence == "" {
			out = append(out, strings.TrimRight(line, "\n"))
		}
	}
	return strings.Join(out, " ")
}

// namesGo reports whether a chain reads as Go rather than as a column, a state,
// an environment variable or an SQL keyword: it mixes upper and lower case.
func namesGo(chain string) bool {
	return strings.ContainsFunc(chain, unicode.IsUpper) && strings.ContainsFunc(chain, unicode.IsLower)
}

// addFields records the members of a type, which a package also answers to, so
// that store.Method finds a method of a store type.
func (idx *Index) addFields(pkg, typ string, expr ast.Expr) {
	var list *ast.FieldList
	switch t := expr.(type) {
	case *ast.StructType:
		list = t.Fields
	case *ast.InterfaceType:
		list = t.Methods
	case *ast.Ident, *ast.SelectorExpr:
		// A defined or aliased type: it carries the members of the other.
		idx.embedded[typ] = append(idx.embedded[typ], typeName(t))
		return
	default:
		return
	}
	for _, field := range list.List {
		if len(field.Names) == 0 {
			name := typeName(field.Type)
			idx.embedded[typ] = append(idx.embedded[typ], name)
			idx.member(typ, name)
			continue
		}
		for _, name := range field.Names {
			idx.member(typ, name.Name)
			idx.packages[pkg][name.Name] = true //nolint:nilaway // the package map is created before its members are added
		}
		if nested, ok := field.Type.(*ast.StructType); ok {
			idx.addFields(pkg, field.Names[0].Name, nested)
		}
	}
}

// has resolves a name, a pkg.Name, a Type.Member or a variable.member chain.
func (idx *Index) has(chain string) bool {
	parts := strings.Split(chain, ".")
	if len(parts) == 1 {
		return idx.known(chain)
	}
	head, rest := parts[0], parts[1:]
	if idx.imported[head+"."+rest[0]] {
		return idx.allKnown(rest[1:])
	}
	if pkg, ok := idx.packages[head]; ok && pkg[rest[0]] {
		return idx.chainOnType(rest[0], rest[1:])
	}
	_, isType := idx.members[head]
	isType = isType || len(idx.embedded[head]) > 0
	if isType && idx.chainOnType(head, rest) {
		return true
	}
	// A package or an exported type that lacks the member is a stale
	// reference. A lower case head is a variable, so only the members it
	// selects can be checked.
	if _, isPackage := idx.packages[head]; isPackage || isType && startsUpper(head) {
		return false
	}
	return idx.allKnown(rest)
}

func (idx *Index) chainOnType(typ string, rest []string) bool {
	if len(rest) == 0 {
		return true
	}
	return idx.hasMember(typ, rest[0], map[string]bool{}) && idx.allKnown(rest[1:])
}

func (idx *Index) hasMember(typ, name string, seen map[string]bool) bool {
	if idx.members[typ][name] {
		return true
	}
	seen[typ] = true
	for _, inner := range idx.embedded[typ] {
		if !seen[inner] && idx.hasMember(inner, name, seen) {
			return true
		}
	}
	return false
}

// known reports whether a name is declared, or used from an imported package
// as a selector or a literal key.
func (idx *Index) known(name string) bool {
	return idx.names[name] || idx.used[name]
}

func (idx *Index) allKnown(parts []string) bool {
	for _, part := range parts {
		if !idx.known(part) {
			return false
		}
	}
	return true
}

// hasPrefix resolves a wildcard such as With* or domain.Scope*.
func (idx *Index) hasPrefix(chain string) bool {
	names := idx.names
	prefix := chain
	if head, rest, ok := strings.Cut(chain, "."); ok {
		pkg, found := idx.packages[head]
		if !found {
			return false
		}
		names, prefix = pkg, rest
	}
	for name := range names {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

var (
	headingLine = regexp.MustCompile(`(?m)^#{1,6}\s+(.*)$`)
	nonSlug     = regexp.MustCompile(`[^a-z0-9 -]`)
	spaceRun    = regexp.MustCompile(` +`)
)

// CheckLinks returns one message for every relative link in content, a document
// at path, that names a missing file or a missing Markdown heading.
func CheckLinks(path, content string) []string {
	var problems []string
	for _, m := range mdLink.FindAllStringSubmatch(codeSpan.ReplaceAllString(prose(content), "code"), -1) {
		target := m[1]
		if strings.Contains(target, "://") || strings.HasPrefix(target, "mailto:") {
			continue
		}
		file, anchor, _ := strings.Cut(target, "#")
		dest := path
		if file != "" {
			dest = filepath.Join(filepath.Dir(path), file)
		}
		if _, err := os.Stat(dest); err != nil {
			problems = append(problems, fmt.Sprintf("link %q does not resolve", target))
			continue
		}
		if anchor == "" || filepath.Ext(dest) != ".md" {
			continue
		}
		body, err := os.ReadFile(dest)
		if err != nil {
			problems = append(problems, fmt.Sprintf("link %q cannot be read: %v", target, err))
			continue
		}
		if !hasAnchor(string(body), anchor) {
			problems = append(problems, fmt.Sprintf("link %q has no matching heading", target))
		}
	}
	return problems
}

// hasAnchor reports whether a Markdown document has a heading with this slug.
func hasAnchor(content, anchor string) bool {
	for _, m := range headingLine.FindAllStringSubmatch(content, -1) {
		slug := nonSlug.ReplaceAllString(strings.ToLower(strings.ReplaceAll(m[1], "`", "")), "")
		if spaceRun.ReplaceAllString(strings.TrimSpace(slug), "-") == anchor {
			return true
		}
	}
	return false
}

func startsUpper(name string) bool {
	first, _ := utf8.DecodeRuneInString(name)
	return unicode.IsUpper(first)
}
