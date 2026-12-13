package runstatelint

import (
	"regexp"
	"slices"
	"strings"
)

var sqlToken = regexp.MustCompile(`(?s)--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|\$\d+|[A-Za-z_]\w*|\d+|\S`)

// fragmentAlias is the alias runs has in a condition that is written on its own, to be put into a
// statement later.
const fragmentAlias = "r"

// term is one token of a statement, or a parenthesized group of terms.
type term struct {
	word  string
	group []term
}

func (t term) is(words ...string) bool { return t.group == nil && slices.Contains(words, t.word) }

// findsRunsByStateAlone reports whether a statement, or a part of one, has a query that takes the
// runs of some states and names neither index_state nor the ids of the runs.
func findsRunsByStateAlone(sql string) bool {
	if !strings.Contains(sql, "state") {
		return false
	}
	terms, _ := parseTerms(tokenize(sql))
	return queryFindsByStateAlone(terms)
}

// tokenize splits a statement into words in lower case, without its comments.
func tokenize(sql string) []string {
	tokens := sqlToken.FindAllString(sql, -1)
	tokens = slices.DeleteFunc(tokens, func(token string) bool {
		return strings.HasPrefix(token, "--") || strings.HasPrefix(token, "/*")
	})
	for i, token := range tokens {
		if token[0] != '\'' {
			tokens[i] = strings.ToLower(token)
		}
	}
	return tokens
}

// parseTerms reads terms up to the parenthesis that closes the group, and returns what follows it.
// A part of a statement may leave a group open, or close one it did not open.
func parseTerms(tokens []string) (terms []term, rest []string) {
	for len(tokens) > 0 {
		token := tokens[0]
		tokens = tokens[1:]
		switch token {
		case "(":
			group, after := parseTerms(tokens)
			if group == nil {
				group = []term{}
			}
			terms, tokens = append(terms, term{group: group}), after
		case ")":
			return terms, tokens
		default:
			terms = append(terms, term{word: token})
		}
	}
	return terms, nil
}

// query is one SELECT, UPDATE, INSERT or DELETE, without the queries inside it.
type query struct {
	// aliases are the names runs has in it.
	aliases []string
	// joined are the aliases of a runs that is joined to a table read before it.
	joined []string
	// where and on are its conditions.
	where, on []term
	// fragment is set for a condition on its own. A bare column in it can be one of any table, or
	// the target of a SET list, so only a qualified one counts.
	fragment bool
}

// queryFindsByStateAlone checks a query and the ones inside it.
func queryFindsByStateAlone(terms []term) bool {
	start := 0
	for i := 0; i <= len(terms); i++ {
		if i < len(terms) && !terms[i].is("union", "intersect", "except") {
			continue
		}
		if readQuery(terms[start:i]).findsByStateAlone() {
			return true
		}
		start = i + 1
	}
	return slices.ContainsFunc(nestedQueries(terms), queryFindsByStateAlone)
}

// nestedQueries returns the queries in the parentheses of terms, at any depth of plain grouping.
func nestedQueries(terms []term) [][]term {
	var nested [][]term
	for _, t := range terms {
		switch {
		case t.group == nil:
		case isQuery(t.group):
			nested = append(nested, t.group)
		default:
			nested = append(nested, nestedQueries(t.group)...)
		}
	}
	return nested
}

func isQuery(group []term) bool {
	if len(group) == 0 {
		return false
	}
	return group[0].is("select", "with", "update", "insert", "delete") || group[0].group != nil && isQuery(group[0].group)
}

func readQuery(terms []term) *query {
	q := &query{}
	section := ""
	for i, t := range terms {
		switch {
		case t.is("select", "set", "returning", "group", "having", "order", "limit", "values", "where", "on"):
			section = t.word
		case t.is("from", "join", "update", "using", "into"):
			// FOR UPDATE ends a query, and DO UPDATE is about the row of the insert.
			section = t.word
			q.readTable(terms[i+1:], t.is("join"))
		case t.is(",") && (section == "from" || section == "using"):
			q.readTable(terms[i+1:], true)
		case section == "where":
			q.where = append(q.where, t)
		case section == "on":
			q.on = append(q.on, t)
		}
	}
	if section == "" {
		return &query{aliases: []string{fragmentAlias}, where: terms, fragment: true}
	}
	return q
}

// readTable adds the alias of runs when terms start with it.
func (q *query) readTable(terms []term, joined bool) {
	if len(terms) > 0 && terms[0].is("only") {
		terms = terms[1:]
	}
	if len(terms) == 0 || !terms[0].is("runs") {
		return
	}
	names := []string{"runs"}
	terms = terms[1:]
	if len(terms) > 0 && terms[0].is("as") {
		terms = terms[1:]
	}
	if len(terms) > 0 && terms[0].group == nil && !terms[0].is("where", "on", "set", "join", "left", "inner",
		"cross", "order", "group", "limit", "for", "using", "returning", ",", ";") {
		names = []string{terms[0].word}
	}
	q.aliases = append(q.aliases, names...)
	if joined {
		q.joined = append(q.joined, names...)
	}
}

func (q *query) findsByStateAlone() bool {
	if len(q.aliases) == 0 {
		return false
	}
	// The ON of a runs that other tables are joined to reads those tables by the id of the run, not
	// the run by its id.
	byID := q.hasEquality(q.where, q.aliases, "id") || q.hasEquality(q.on, q.joined, "id")
	conditions := slices.Concat(q.where, q.on)
	return q.hasEquality(conditions, q.aliases, "state") && !q.hasEquality(conditions, q.aliases, "index_state") && !byID
}

// hasEquality reports whether terms hold "column =" or "column IN", on either side of an equals
// sign, for a column of one of the aliases or, in a whole query, with no alias. A condition in
// parentheses followed by IS is not one: that form is written to keep the planner from using an
// index for it.
func (q *query) hasEquality(terms []term, aliases []string, column string) bool {
	if len(aliases) == 0 {
		return false
	}
	for i, t := range terms {
		after := terms[i+1:]
		if t.group != nil {
			if !isQuery(t.group) && !startsWith(after, "is") && q.hasEquality(t.group, aliases, column) {
				return true
			}
			continue
		}
		if !t.is(column) {
			continue
		}
		before, ok := q.beforeColumn(terms[:i], aliases)
		if ok && (startsWith(after, "=", "in") || endsWithEquals(before)) {
			return true
		}
	}
	return false
}

// beforeColumn takes the alias of a column off the end of the terms before it, and reports whether
// the column is one of the aliases.
func (q *query) beforeColumn(before []term, aliases []string) ([]term, bool) {
	n := len(before)
	if n >= 2 && before[n-1].is(".") {
		return before[:n-2], before[n-2].is(aliases...)
	}
	return before, !q.fragment
}

func startsWith(terms []term, words ...string) bool {
	return len(terms) > 0 && terms[0].is(words...)
}

// endsWithEquals reports whether terms end with an equals sign that is not part of <=, >= or !=.
func endsWithEquals(terms []term) bool {
	n := len(terms)
	if n == 0 || !terms[n-1].is("=") {
		return false
	}
	return n == 1 || !terms[n-2].is("<", ">", "!")
}
