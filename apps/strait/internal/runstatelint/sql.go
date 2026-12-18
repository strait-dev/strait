package runstatelint

import (
	"regexp"
	"slices"
	"strings"
)

var sqlToken = regexp.MustCompile(`(?s)--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|"\w+"|\$\d+|[A-Za-z_]\w*|\d+|\S`)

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

// tokenize splits a statement into words in lower case, without its comments, the quotes of its names
// and the schema public.
func tokenize(sql string) []string {
	tokens := sqlToken.FindAllString(sql, -1)
	tokens = slices.DeleteFunc(tokens, func(token string) bool {
		return strings.HasPrefix(token, "--") || strings.HasPrefix(token, "/*")
	})
	for i, token := range tokens {
		if token[0] != '\'' {
			tokens[i] = strings.ToLower(strings.Trim(token, `"`))
		}
	}
	unqualified := tokens[:0]
	for i := 0; i < len(tokens); i++ {
		if tokens[i] == "public" && i+1 < len(tokens) && tokens[i+1] == "." {
			i++
			continue
		}
		unqualified = append(unqualified, tokens[i])
	}
	return unqualified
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
	// where and on are its conditions. on holds a group for each join.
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
		if t.is("on") {
			q.on = append(q.on, term{group: []term{}})
		}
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
			join := &q.on[len(q.on)-1]
			join.group = append(join.group, t)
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
	if q.isNarrowed(q.where, q.aliases) || q.isNarrowed(q.on, q.joined) {
		return false
	}
	return q.readsByState(q.where, q.aliases) || q.readsByState(q.on, q.joined)
}

// readsByState reports whether one side of an OR in terms, or the whole when there is none, compares
// state and is not narrowed.
func (q *query) readsByState(terms []term, idAliases []string) bool {
	return slices.ContainsFunc(sidesOfOr(terms), func(side []term) bool {
		if q.isNarrowed(side, idAliases) {
			return false
		}
		return q.hasEquality(side, q.aliases, "state") || slices.ContainsFunc(conditionGroups(side), func(group []term) bool {
			return q.readsByState(group, idAliases)
		})
	})
}

// isNarrowed reports whether terms reach runs by index_state or by the id of the run, on every side
// of an OR: one side without them reads the whole table.
func (q *query) isNarrowed(terms []term, idAliases []string) bool {
	for _, side := range sidesOfOr(terms) {
		if !q.hasEquality(side, q.aliases, "index_state") && !q.hasEquality(side, idAliases, "id") &&
			!slices.ContainsFunc(conditionGroups(side), func(group []term) bool { return q.isNarrowed(group, idAliases) }) {
			return false
		}
	}
	return true
}

// sidesOfOr splits terms at each OR outside parentheses.
func sidesOfOr(terms []term) [][]term {
	var sides [][]term
	start := 0
	for i, t := range terms {
		if t.is("or") {
			sides = append(sides, terms[start:i])
			start = i + 1
		}
	}
	return append(sides, terms[start:])
}

// conditionGroups returns the conditions in parentheses among terms. One that is followed by IS is
// left out: that form is written to keep the planner from using an index for it.
func conditionGroups(terms []term) [][]term {
	var groups [][]term
	for i, t := range terms {
		if t.group != nil && !isQuery(t.group) && !startsWith(terms[i+1:], "is") {
			groups = append(groups, t.group)
		}
	}
	return groups
}

// hasEquality reports whether terms hold "column =" or "column IN" outside parentheses, on either
// side of an equals sign, for a column of one of the aliases or, in a whole query, with no alias. No
// index serves a column that is cast, so only a cast state counts.
func (q *query) hasEquality(terms []term, aliases []string, column string) bool {
	if len(aliases) == 0 {
		return false
	}
	for i, t := range terms {
		if !t.is(column) {
			continue
		}
		after := terms[i+1:]
		if column == "state" {
			after = afterCast(after)
		}
		before, ok := q.beforeColumn(terms[:i], aliases)
		if ok && (startsWith(after, "=", "in") || endsWithEquals(before)) {
			return true
		}
	}
	return false
}

// afterCast takes the casts of a column, such as ::text, off the terms after it.
func afterCast(after []term) []term {
	const cast = 3 // two colons and the type
	for len(after) >= cast && after[0].is(":") && after[1].is(":") {
		after = after[cast:]
	}
	return after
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
