package workflows

import (
	"fmt"

	"github.com/google/uuid"

	"strait/internal/domain"
)

// A reference of the walk that a client does before it runs any new step (protocol, section 5, and the rules of
// specs/workflowversion). The server never walks code; these tests use it to state the contract that the met
// count the server checks comes from, and run what it finds through the server's own decisions.

// codeItem is one call of the code of a workflow: a step of a type, a race of steps, an all of branches, or a
// patch with the code of its new and its old way.
type codeItem struct {
	kind     string // "step", "race", "all", "patch"
	name     string
	stepType domain.StepType
	branches map[string][]codeItem // race and all: label -> code
	yes, no  []codeItem            // patch
}

func runStep(name string) codeItem {
	return codeItem{kind: "step", name: name, stepType: domain.StepTypeRun}
}

func sleepStep(name string) codeItem {
	return codeItem{kind: "step", name: name, stepType: domain.StepTypeSleep}
}

func raceOf(name string, branches map[string][]codeItem) codeItem {
	return codeItem{kind: "race", name: name, branches: branches}
}

func allOf(name string, branches map[string][]codeItem) codeItem {
	return codeItem{kind: "all", name: name, branches: branches}
}

func patchOf(id string, yes, no []codeItem) codeItem {
	return codeItem{kind: "patch", name: id, yes: yes, no: no}
}

// journalRow is a saved step as the walk sees it.
type journalRow struct {
	branch, name string
	counter      int
	stepType     domain.StepType
}

func (r journalRow) key() uuid.UUID { return domain.StepKey(r.branch, r.name, r.counter) }

// walkResult is what the walk found.
type walkResult struct {
	met     int
	changed bool
	// next holds the steps the code would save now, as branch/name#counter. Empty: the function returned.
	next []string
	// patched holds the answer of each patch the code asked, by branch/id.
	patched map[string]bool
}

type walker struct {
	journal  map[uuid.UUID]journalRow
	visited  map[uuid.UUID]bool
	counters map[string]int
	changed  bool
	next     []string
	patched  map[string]bool
}

// walk walks code over journal, as a client does before its first new step.
func walk(code []codeItem, journal []journalRow) walkResult {
	w := &walker{
		journal: map[uuid.UUID]journalRow{}, visited: map[uuid.UUID]bool{}, counters: map[string]int{},
		patched: map[string]bool{},
	}
	for _, row := range journal {
		w.journal[row.key()] = row
	}
	w.branch("", code)
	met := len(w.visited)
	return walkResult{met: met, changed: w.changed || met != len(w.journal), next: w.next, patched: w.patched}
}

// branch walks one branch path until its end (true) or a step without a row (false).
func (w *walker) branch(path string, code []codeItem) bool {
	for _, item := range code {
		if !w.item(path, item) {
			return false
		}
	}
	return true
}

func (w *walker) count(path, name string) int {
	id := path + "\x00" + name
	n := w.counters[id]
	w.counters[id] = n + 1
	return n
}

func (w *walker) item(path string, item codeItem) bool {
	switch item.kind {
	case "step":
		return w.saved(path, item.name, w.count(path, item.name), item.stepType)
	case "race":
		counter := w.count(path, item.name)
		key := domain.StepKey(path, item.name, counter)
		if _, ok := w.journal[key]; ok {
			// A saved winner stands for its whole race: every row under it counts as met (rule 3).
			w.visited[key] = true
			w.meetUnder(fmt.Sprintf("%s:%d:", item.name, counter))
			return true
		}
		for _, label := range sortedLabels(item.branches) {
			w.branch(sub(path, item.name, counter, label), item.branches[label])
		}
		return false
	case "all":
		counter := w.count(path, item.name)
		done := true
		for _, label := range sortedLabels(item.branches) {
			if !w.branch(sub(path, item.name, counter, label), item.branches[label]) {
				done = false
			}
		}
		return done
	default:
		return w.patch(path, item)
	}
}

// patch answers step.patched(id): marker saved, yes; no marker and rows of this branch path the walk has not met,
// no, the run passed here on the old way; else the marker is new work, and yes once it is saved (rule 5).
func (w *walker) patch(path string, item codeItem) bool {
	key := domain.StepKey(path, item.name, 0)
	label := path + "/" + item.name
	if row, ok := w.journal[key]; ok {
		if row.stepType != domain.StepTypePatched {
			w.changed = true
		}
		w.visited[key] = true
		w.patched[label] = true
		return w.branch(path, item.yes)
	}
	for k, row := range w.journal {
		if row.branch == path && !w.visited[k] {
			w.patched[label] = false
			return w.branch(path, item.no)
		}
	}
	w.next = append(w.next, label+"#0")
	return false
}

func (w *walker) saved(path, name string, counter int, stepType domain.StepType) bool {
	key := domain.StepKey(path, name, counter)
	row, ok := w.journal[key]
	if !ok {
		w.next = append(w.next, fmt.Sprintf("%s/%s#%d", path, name, counter))
		return false
	}
	if row.stepType != stepType {
		w.changed = true
	}
	w.visited[key] = true
	return true
}

// meetUnder counts every row whose branch path starts with a segment of the decided group as met.
func (w *walker) meetUnder(segment string) {
	for k, row := range w.journal {
		if len(row.branch) >= len(segment) && hasSegment(row.branch, segment) {
			w.visited[k] = true
		}
	}
}

func hasSegment(branch, prefix string) bool {
	for i := 0; i+len(prefix) <= len(branch); i++ {
		if (i == 0 || branch[i-1] == '/') && branch[i:i+len(prefix)] == prefix {
			return true
		}
	}
	return false
}

func sub(path, group string, counter int, label string) string {
	segment := fmt.Sprintf("%s:%d:%s", group, counter, label)
	if path == "" {
		return segment
	}
	return path + "/" + segment
}

func sortedLabels(branches map[string][]codeItem) []string {
	labels := make([]string, 0, len(branches))
	for label := range branches {
		labels = append(labels, label)
	}
	for i := 1; i < len(labels); i++ {
		for j := i; j > 0 && labels[j] < labels[j-1]; j-- {
			labels[j], labels[j-1] = labels[j-1], labels[j]
		}
	}
	return labels
}

// rowsOf is the journal a run of code saves when nothing changes and every step succeeds, up to stop rows.
func rowsOf(code []codeItem, stop int) []journalRow {
	var rows []journalRow
	for len(rows) < stop {
		result := walk(code, rows)
		if len(result.next) == 0 {
			break
		}
		rows = append(rows, rowFor(code, result.next[0]))
	}
	return rows
}

// rowFor turns the first new work of a walk into the row its save writes.
func rowFor(code []codeItem, next string) journalRow {
	var branch, name string
	var counter int
	at := len(next) - 1
	for next[at] != '#' {
		at--
	}
	_, _ = fmt.Sscanf(next[at+1:], "%d", &counter)
	slash := at - 1
	for slash >= 0 && next[slash] != '/' {
		slash--
	}
	branch, name = next[:max(slash, 0)], next[slash+1:at]
	return journalRow{branch: branch, name: name, counter: counter, stepType: typeOf(code, name)}
}

func typeOf(code []codeItem, name string) domain.StepType {
	for _, item := range code {
		switch {
		case item.kind == "step" && item.name == name:
			return item.stepType
		case item.kind == "patch" && item.name == name:
			return domain.StepTypePatched
		}
		for _, inner := range [][]codeItem{item.yes, item.no} {
			if t := typeOf(inner, name); t != "" {
				return t
			}
		}
		for _, label := range sortedLabels(item.branches) {
			if t := typeOf(item.branches[label], name); t != "" {
				return t
			}
		}
	}
	return ""
}
