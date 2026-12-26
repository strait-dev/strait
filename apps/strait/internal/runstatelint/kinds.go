package runstatelint

import (
	"go/ast"
	"go/token"
	"slices"
	"strings"
)

// kindsMark starts the comment that says which run kinds the statement under it covers.
const kindsMark = "run-kinds:"

// runKinds are the values a kindsMark may list. They are the kinds of domain.RunKind; "all" is for
// a statement that is right for every kind, also for one that is added later.
var runKinds = []string{"job", "workflow", "pipeline", "agent", "external", "all"}

const (
	missingKinds = "does not say which run kinds it covers: compare kind in the statement, or write // " +
		kindsMark + " <kinds>. <reason> above it"
	badKinds    = "the comment is not // " + kindsMark + " <kinds>. <reason>, with kinds of "
	unusedKinds = "the comment is above no statement on runs that needs it: remove it"
)

// CheckKinds returns, by file and line, every statement on runs that does not say which run kinds
// it covers, and every comment that is wrong or is not needed. It reads the files Check reads.
func CheckKinds(root string) ([]Problem, error) {
	sources, err := parseTree(root)
	if err != nil {
		return nil, err
	}
	texts := packageTexts(sources)
	var problems []Problem
	for _, src := range sources {
		problems = append(problems, src.kindProblems(texts)...)
	}
	sortProblems(problems)
	return problems, nil
}

func (src source) kindProblems(texts map[string]ast.Expr) []Problem {
	line := func(pos token.Pos) int { return src.fset.Position(pos).Line }
	marks := src.exemptions(kindsMark)
	var problems []Problem
	for _, text := range src.statements(texts, leavesKindOpen) {
		if leavesKindOpen(text.sql) && !marks.cover(text.nodes, line) {
			problems = append(problems, Problem{File: src.name, Line: line(text.pos), Message: missingKinds, In: declaredIn(text.nodes)})
		}
	}
	for _, mark := range marks {
		switch {
		case !validKinds(mark.reason):
			problems = append(problems, Problem{File: src.name, Line: mark.line, Message: badKinds + strings.Join(runKinds, ", ")})
		case !mark.used:
			problems = append(problems, Problem{File: src.name, Line: mark.line, Message: unusedKinds})
		}
	}
	return problems
}

// declaredIn names the top-level declaration around a statement.
func declaredIn(nodes []ast.Node) string {
	for _, node := range nodes {
		switch n := node.(type) {
		case *ast.FuncDecl:
			return n.Name.Name
		case *ast.ValueSpec:
			return n.Names[0].Name
		}
	}
	return ""
}

// validKinds reports whether a comment lists known kinds, then gives a reason.
func validKinds(comment string) bool {
	list, reason, found := strings.Cut(comment, ".")
	if !found || strings.TrimSpace(reason) == "" {
		return false
	}
	kinds := strings.Split(list, ",")
	for _, kind := range kinds {
		if !slices.Contains(runKinds, strings.TrimSpace(kind)) {
			return false
		}
	}
	return len(kinds) == 1 || !strings.Contains(list, "all")
}

// leavesKindOpen reports whether a statement, or a part of one, has a query that reads or writes
// runs and compares no kind. An INSERT has to name the column.
func leavesKindOpen(sql string) bool {
	if !strings.Contains(strings.ToLower(sql), "runs") {
		return false
	}
	terms, _ := parseTerms(tokenize(sql))
	return queryLeavesKindOpen(terms)
}

func queryLeavesKindOpen(terms []term) bool {
	start := 0
	for i := 0; i <= len(terms); i++ {
		if i < len(terms) && !terms[i].is("union", "intersect", "except") {
			continue
		}
		if leavesOwnKindOpen(terms[start:i]) {
			return true
		}
		start = i + 1
	}
	return slices.ContainsFunc(nestedQueries(terms), queryLeavesKindOpen)
}

func leavesOwnKindOpen(terms []term) bool {
	q := readQuery(terms)
	if len(q.aliases) == 0 || q.fragment || isProse(terms) {
		return false
	}
	if columns, ok := insertedColumns(terms); ok {
		return !slices.ContainsFunc(columns, func(t term) bool { return t.is("kind") })
	}
	return !q.comparesKind(slices.Concat(q.where, q.on))
}

// isProse reports whether terms are a message such as "delete from runs: %w", which reads like a
// statement up to the colon, or a sentence that ends in "from runs.".
func isProse(terms []term) bool {
	for i, t := range terms {
		rest := terms[i+1:]
		if t.is("runs") && (startsWith(rest, ":") || len(rest) == 1 && startsWith(rest, ".")) {
			return true
		}
	}
	return false
}

// insertedColumns returns the columns of an INSERT INTO runs, or INTO runs AS an alias.
func insertedColumns(terms []term) ([]term, bool) {
	for i := 2; i < len(terms)-1; i++ {
		if !terms[i].is("runs") || !terms[i-1].is("into") {
			continue
		}
		columns := i + 1
		if terms[columns].is("as") {
			columns += 2
		}
		if columns < len(terms) && terms[columns].group != nil {
			return terms[columns].group, true
		}
	}
	return nil, false
}

// comparesKind reports whether terms compare the kind of runs in any way: =, <>, IN, NOT IN or ANY.
func (q *query) comparesKind(terms []term) bool {
	for i, t := range terms {
		if t.group != nil {
			if !isQuery(t.group) && q.comparesKind(t.group) {
				return true
			}
			continue
		}
		if !t.is("kind") {
			continue
		}
		before, ok := q.beforeColumn(terms[:i], q.aliases)
		if ok && (startsWith(afterCast(terms[i+1:]), "=", "<", "!", "in", "not") || endsWithEquals(before)) {
			return true
		}
	}
	return false
}
