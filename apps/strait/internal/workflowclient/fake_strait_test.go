package workflowclient

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// straitScript is how the fake Strait of flows.json answers.
type straitScript struct {
	// Tries is the number of tries of a step, by name. Absent means 1.
	Tries map[string]int `json:"tries"`
	// RetryInMS is the delay of the next try, by name. Absent means 0.
	RetryInMS map[string]int64 `json:"retry_in_ms"`
	// Open is the row that a wait gets when it opens, by name: it resolved already.
	Open map[string]Row `json:"open"`
	// ResolveAfter resolves waits, by name, when the step of the key is saved.
	ResolveAfter map[string][]string `json:"resolve_after"`
	// Errors answers the request of that number, counted from 1, with an error.
	Errors []struct {
		Request int    `json:"request"`
		Status  int    `json:"status"`
		Code    string `json:"code"`
	} `json:"errors"`
	// PauseOnSave answers the save of that number, counted from 1, with pause.
	PauseOnSave int `json:"pause_on_save"`
	// Pages are the pages of the journal after a key.
	Pages map[string]Page `json:"pages"`
}

// fakeStrait answers the routes under /sdk/v1/runs/{run_id} as the protocol says, for one run.
type fakeStrait struct {
	script straitScript
	token  string

	mu        sync.Mutex
	rows      map[stepID]*Row
	order     []stepID
	requests  [][]byte // every save request, as sent
	saves     [][]byte // the save requests that were saved
	resolved  map[string]bool
	seen      int
	values    map[string][]byte
	uploads   int
	badBodies int
}

func newFakeStrait(script straitScript, token string, journal []Row) *fakeStrait {
	f := &fakeStrait{
		script: script, token: token, rows: make(map[stepID]*Row), resolved: make(map[string]bool),
		values: make(map[string][]byte),
	}
	for i := range journal {
		f.put(journal[i])
	}
	return f
}

func (f *fakeStrait) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.token || r.Header.Get(headerProtocol) != Version {
		writeAnswer(w, http.StatusUnauthorized, errorJSON("authentication_required"))
		return
	}
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/steps"):
		f.save(w, r)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/steps"):
		f.page(w, r)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/values"):
		f.upload(w, r)
	case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/values/"):
		f.download(w, r)
	default:
		writeAnswer(w, http.StatusNotFound, errorJSON("not_found"))
	}
}

func (f *fakeStrait) put(row Row) {
	id := row.id()
	if _, ok := f.rows[id]; !ok {
		f.order = append(f.order, id)
	}
	f.rows[id] = &row
}

func errorJSON(code string) []byte {
	return []byte(`{"error":{"code":"` + code + `","message":"fake"},"request_id":"req_1"}`)
}

func writeAnswer(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (f *fakeStrait) save(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, body)
	for _, e := range f.script.Errors {
		if e.Request == len(f.requests) {
			writeAnswer(w, e.Status, errorJSON(e.Code))
			return
		}
	}
	var request SaveRequest
	if err := decode(body, &request); err != nil || len(request.Steps) == 0 || mixed(request.Steps) {
		f.badBodies++
		writeAnswer(w, http.StatusBadRequest, errorJSON("bad_request"))
		return
	}
	f.saves = append(f.saves, body)
	reply := SaveReply{Saved: make([]SavedStep, len(request.Steps))}
	for i := range request.Steps {
		reply.Saved[i] = f.saveStep(&request.Steps[i], &reply)
	}
	reply.Seen = f.seen
	reply.Pause = f.script.PauseOnSave == len(f.saves)
	out, _ := encode(&reply)
	writeAnswer(w, http.StatusOK, out)
}

func mixed(steps []StepWrite) bool {
	waits := 0
	for i := range steps {
		if steps[i].State == stateWaiting {
			waits++
		}
	}
	return waits != 0 && waits != len(steps)
}

// saveStep saves one step as Strait does: the first save wins, a repeat gets the saved row.
func (f *fakeStrait) saveStep(step *StepWrite, reply *SaveReply) SavedStep {
	id := step.id()
	if old := f.rows[id]; old != nil && (old.final() || old.State == stateWaiting || step.Attempt <= old.tries()) {
		return savedOf(old, false)
	}
	row := Row{
		Branch: step.Branch, Name: step.Name, Counter: step.Counter, Type: step.Type, State: step.State,
		Attempt: step.Attempt, Result: step.Result, ResultRef: step.ResultRef, Error: step.Error, DecidedBy: step.DecidedBy,
	}
	switch {
	case step.State == stateFailed && (step.Type == typeRun || step.Type == typeCleanup):
		if step.Error.retryable() && row.tries() < max(f.script.Tries[step.Name], 1) {
			delay := f.script.RetryInMS[step.Name]
			row.State, row.Attempt, row.RetryInMS = stateRunning, row.tries(), &delay
		}
	case step.State == stateWaiting:
		if f.loserBranch(step.Branch) {
			row.State, row.Error = stateFailed, &ErrorBody{Type: TypeBranchCanceled, Message: "another branch decided"}
		} else if open, ok := f.script.Open[step.Name]; ok {
			row.State, row.Result, row.DecidedBy, row.TimedOut = open.State, open.Result, open.DecidedBy, open.TimedOut
		} else if f.resolved[step.Name] {
			row.State = stateCompleted
		}
	case step.Type == typeDefer:
		row.Order = 1
		for _, other := range f.rows {
			if other.Type == typeDefer {
				row.Order++
			}
		}
	}
	f.put(row)
	if step.Type == typeRace || step.Type == typeAll {
		f.closeLosers(id, step.DecidedBy)
	}
	for _, name := range f.script.ResolveAfter[step.Name] {
		f.resolve(name, reply)
	}
	return savedOf(&row, true)
}

func savedOf(row *Row, fresh bool) SavedStep {
	saved := SavedStep{
		Fresh: fresh, State: row.State, RetryInMS: row.RetryInMS, DecidedBy: row.DecidedBy, TimedOut: row.TimedOut,
		Child: row.Child,
	}
	if row.Attempt > 1 {
		saved.Attempt = row.Attempt
	}
	if !fresh || row.State == stateCompleted && row.Type != typeRun {
		saved.Result, saved.ResultRef = row.Result, row.ResultRef
	}
	if !fresh || row.State == stateFailed {
		saved.Error = row.Error
	}
	return saved
}

// closeLosers closes the open waits under the branches that did not decide a group.
func (f *fakeStrait) closeLosers(group stepID, winner string) {
	prefix := group.groupPath()
	for _, row := range f.rows {
		if strings.HasPrefix(row.Branch, prefix) && !strings.HasPrefix(row.Branch, prefix+escapePath(winner)) &&
			row.State == stateWaiting {
			row.State, row.Error = stateFailed, &ErrorBody{Type: TypeBranchCanceled, Message: "another branch decided"}
		}
	}
}

// loserBranch reports whether branch is under a decided group, in another branch than the winner.
func (f *fakeStrait) loserBranch(branch string) bool {
	for _, row := range f.rows {
		if (row.Type != typeRace && row.Type != typeAll) || !row.final() {
			continue
		}
		prefix := row.id().groupPath()
		if strings.HasPrefix(branch, prefix) && !strings.HasPrefix(branch, prefix+escapePath(row.DecidedBy)) {
			return true
		}
	}
	return false
}

func (f *fakeStrait) resolve(name string, reply *SaveReply) {
	for _, row := range f.rows {
		if row.Name == name && row.State == stateWaiting {
			row.State = stateCompleted
			f.seen++
			reply.Resolved = append(reply.Resolved, *row)
			return
		}
	}
	f.resolved[name] = true
}

func (f *fakeStrait) page(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	page := Page{Steps: []Row{}}
	if after := query.Get("after"); after != "" {
		page = f.script.Pages[after]
	}
	out, _ := encode(&page)
	writeAnswer(w, http.StatusOK, out)
}

func (f *fakeStrait) upload(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	sum := sha256.Sum256(body)
	if r.Header.Get("Strait-Value-Sha256") != hex.EncodeToString(sum[:]) {
		writeAnswer(w, http.StatusUnprocessableEntity, errorJSON("bad_request"))
		return
	}
	f.mu.Lock()
	f.uploads++
	key := "values/v" + strconv.Itoa(f.uploads)
	f.values[key] = body
	f.mu.Unlock()
	out, _ := encode(&ValueRef{Key: key, Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:])})
	writeAnswer(w, http.StatusCreated, out)
}

func (f *fakeStrait) download(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	f.mu.Lock()
	value, ok := f.values["values/"+id]
	f.mu.Unlock()
	if !ok {
		writeAnswer(w, http.StatusNotFound, errorJSON("not_found"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(value)
}

// journalRows returns the rows of the journal, for a test to compare.
func (f *fakeStrait) journalRows() []Row {
	f.mu.Lock()
	defer f.mu.Unlock()
	rows := make([]Row, 0, len(f.order))
	for _, id := range f.order {
		rows = append(rows, *f.rows[id])
	}
	return rows
}

// snapshot returns what the fake saw, under its lock.
func (f *fakeStrait) snapshot() (requests, saves [][]byte, uploads, badBodies int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests), slices.Clone(f.saves), f.uploads, f.badBodies
}
