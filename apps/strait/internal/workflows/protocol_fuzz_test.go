package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// The fuzz targets of the workflow protocol: every parser of what a customer endpoint, a client or a worker sends,
// and the save path from the body of a save to the rows the statement writes. Each holds for every input: no panic,
// and what a parser accepts is what the store can keep, so a hostile body is refused with a protocol error and
// never fails the statement (a statement that fails for one save fails its whole group, specs/groupcommit rule 1)
// or the end of a call (which would call the run again for ever). Each runs for 30 seconds in the release check:
// go test -run '^$' -fuzz '^FuzzName$' -fuzztime 30s ./internal/workflows/

// textStorable reports text a text column can hold: UTF-8 with no NUL.
func textStorable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// jsonStorable reports a value a json column can hold: JSON in UTF-8. The json type keeps the text as it is.
func jsonStorable(raw []byte) bool {
	return len(raw) == 0 || (utf8.Valid(raw) && json.Valid(raw))
}

// jsonbStorable reports a value a jsonb column can hold: JSON in UTF-8 with no escape of a NUL, no half of a
// surrogate pair, and no number past the range of numeric.
func jsonbStorable(raw []byte) bool {
	if !jsonStorable(raw) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return false
		}
		if n, ok := tok.(json.Number); ok {
			f, _, err := big.ParseFloat(string(n), 10, 64, big.ToNearestEven)
			if err != nil || f.IsInf() || (f.Sign() != 0 && (f.MantExp(nil) > 400000 || f.MantExp(nil) < -50000)) {
				return false
			}
		}
	}
	return !refusedEscape(raw)
}

// refusedEscape finds an escape jsonb refuses inside the strings of raw: \u0000, or a high surrogate with no
// low one after it, or a low one with no high one before it.
func refusedEscape(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !inString {
			inString = c == '"'
			continue
		}
		switch c {
		case '"':
			inString = false
		case '\\':
			if i+1 < len(raw) && raw[i+1] == 'u' && i+5 < len(raw) {
				code, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
				if err != nil {
					return true
				}
				switch {
				case code == 0:
					return true
				case code >= 0xD800 && code <= 0xDBFF:
					low := i + 6
					if low+5 >= len(raw) || raw[low] != '\\' || raw[low+1] != 'u' {
						return true
					}
					next, err := strconv.ParseUint(string(raw[low+2:low+6]), 16, 16)
					if err != nil || next < 0xDC00 || next > 0xDFFF {
						return true
					}
					i = low + 5
					continue
				case code >= 0xDC00 && code <= 0xDFFF:
					return true
				}
				i += 5
				continue
			}
			i++
		}
	}
	return false
}

// fuzzSaveStore is a SaveStore and a WaitStore with no database: it keeps what reaches it and answers saved.
type fuzzSaveStore struct {
	answeringSaveStore

	mu     sync.Mutex
	saves  []store.WorkflowSave
	opens  []store.WorkflowWaitOpening
	policy json.RawMessage
}

func (f *fuzzSaveStore) SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	f.mu.Lock()
	f.saves = append(f.saves, saves...)
	f.mu.Unlock()
	return f.answeringSaveStore.SaveWorkflowSteps(ctx, saves)
}

func (f *fuzzSaveStore) SaveWorkflowStepsTakingValues(ctx context.Context, save store.WorkflowSave) (store.WorkflowSaveAnswer, error) {
	answers, err := f.SaveWorkflowSteps(ctx, []store.WorkflowSave{save})
	return answers[0], err
}

func (f *fuzzSaveStore) GetWorkflowRetryPolicy(context.Context, string) (json.RawMessage, error) {
	return f.policy, nil
}

func (f *fuzzSaveStore) ReadWorkflowRunTimeLeft(context.Context, store.TenantScope, string) (time.Duration, bool, error) {
	return 0, false, nil
}

func (f *fuzzSaveStore) ReadResolvedWorkflowSteps(context.Context, store.ProjectScope, string, int, int) ([]store.JournalRow, bool, error) {
	return nil, false, nil
}

func (f *fuzzSaveStore) OpenWorkflowWaits(_ context.Context, open store.WorkflowWaitOpening, _ store.WaitFilter) (store.WorkflowSaveAnswer, error) {
	f.mu.Lock()
	f.opens = append(f.opens, open)
	f.mu.Unlock()
	steps := make([]store.WorkflowSavedStep, len(open.Steps))
	return store.WorkflowSaveAnswer{Verdict: store.WorkflowSaved, Steps: steps}, nil
}

// take returns what reached the store since the last take.
func (f *fuzzSaveStore) take() ([]store.WorkflowSave, []store.WorkflowWaitOpening) {
	f.mu.Lock()
	defer f.mu.Unlock()
	saves, opens := f.saves, f.opens
	f.saves, f.opens = nil, nil
	return saves, opens
}

// checkStored fails the test for a row the statement could not write or a key that is not the step's.
func checkStored(t *testing.T, row string, saves []store.WorkflowSave, opens []store.WorkflowWaitOpening) {
	t.Helper()
	for si := range saves {
		for i := range saves[si].Steps {
			step := &saves[si].Steps[i]
			for name, text := range map[string]string{
				"branch": step.Branch, "name": step.Name, "type": step.Type, "state": step.State, "decided_by": step.DecidedBy,
			} {
				if !textStorable(text) {
					t.Fatalf("%s: step %d: %s %q reached a text column", row, i, name, text)
				}
			}
			for name, value := range map[string][]byte{"result": step.Result, "result_ref": step.ResultRef, "error": step.Error} {
				if !jsonStorable(value) {
					t.Fatalf("%s: step %d: %s %q reached a json column", row, i, name, value)
				}
			}
			if step.Key != domain.StepKey(step.Branch, step.Name, step.Counter) {
				t.Fatalf("%s: step %d: the key is not that of its branch, name and counter", row, i)
			}
		}
	}
	for oi := range opens {
		for i := range opens[oi].Steps {
			step := &opens[oi].Steps[i]
			if !textStorable(step.Branch) || !textStorable(step.Name) || !textStorable(step.Type) {
				t.Fatalf("%s: wait %d: a text field cannot be stored: %+v", row, i, step)
			}
			if step.Key != domain.StepKey(step.Branch, step.Name, step.Counter) {
				t.Fatalf("%s: wait %d: the key is not that of its branch, name and counter", row, i)
			}
			for _, w := range step.Waits {
				if !textStorable(w.Label) || !textStorable(w.EventKey) {
					t.Fatalf("%s: wait %d: label %q or event key %q reached a text column", row, i, w.Label, w.EventKey)
				}
				if len(w.Filter) > 0 && !jsonbStorable(w.Filter) {
					t.Fatalf("%s: wait %d: filter %q reached a jsonb column", row, i, w.Filter)
				}
				if w.Invoke != nil {
					if !textStorable(w.Invoke.Slug) || !textStorable(w.Invoke.Version) || !textStorable(w.Invoke.Kind) {
						t.Fatalf("%s: wait %d: an invoke names a target that cannot be stored: %+v", row, i, w.Invoke)
					}
					// The input becomes the payload of the child run, a jsonb column.
					if len(w.Invoke.Input) > 0 && !jsonbStorable(w.Invoke.Input) {
						t.Fatalf("%s: wait %d: invoke input %q reaches the payload of a run", row, i, w.Invoke.Input)
					}
				}
			}
		}
	}
}

var fuzzSaveSeeds = []string{
	`{"steps":[{"name":"a","type":"run","state":"completed","result":{"n":1}}]}`,
	`{"met":0,"steps":[{"name":"a","type":"run","state":"completed","result":"x"},{"name":"b","type":"run","state":"failed","attempt":2,"error":{"type":"card_declined","message":"no","retry":false,"data":{"k":1}}}]}`,
	`{"steps":[{"name":"a","type":"run","state":"running","attempt":1,"error":{"message":"again","retry_after_ms":5}}]}`,
	`{"steps":[{"branch":"all:g:0:x","name":"a","counter":2,"type":"run","state":"completed","result":[1,2]}]}`,
	`{"steps":[{"name":"s","type":"sleep","state":"waiting","wait":{"ms":1000}}]}`,
	`{"steps":[{"name":"u","type":"sleep_until","state":"waiting","wait":{"until":"2030-01-01T00:00:00Z"}}]}`,
	`{"steps":[{"name":"e","type":"wait_for_event","state":"waiting","wait":{"event":"order.paid","filter":{"amount":{"gt":1}},"timeout_ms":5000}}]}`,
	`{"steps":[{"name":"i","type":"invoke","state":"waiting","wait":{"invoke":{"kind":"job","slug":"send"},"input":{"to":"a"}}}]}`,
	`{"steps":[{"name":"d","type":"select","state":"waiting","branches":{"a":{"ms":1},"b":{"event":"e"}}}]}`,
	`{"steps":[{"name":"a","type":"run","state":"completed","result_ref":{"key":"k","size":300000,"sha256":"` + strings.Repeat("ab", 32) + `"}}]}`,
	`{"steps":[{"name":"a\u0000","type":"run","state":"completed","result":"\ud800"}]}`,
	`{"steps":[{"name":"a","type":"run","state":"completed","decided_by":"\u0000","result":1e999999}]}`,
	`{"steps":[{"name":"e","type":"wait_for_event","state":"waiting","wait":{"event":"k\u0000","filter":{"a":"\u0000"}}}]}`,
	`{"steps":[{"name":"i","type":"invoke","state":"waiting","wait":{"invoke":{"kind":"workflow","slug":"w"},"input":{"s":"\udc00"}}}]}`,
	`{"steps":[]}`,
	`[[[[[[[[[[`,
}

// FuzzStepRoutesSave sends any body to POST /sdk/v1/runs/{runID}/steps, through the token check, the decode, every
// check of the protocol and the preparation of the rows, to a store that keeps what reaches it.
func FuzzStepRoutesSave(f *testing.F) {
	const row = "PROTO-035"
	for _, seed := range fuzzSaveSeeds {
		f.Add([]byte(seed))
	}
	db := &fuzzSaveStore{}
	saver := NewSaver(db)
	saver.SetEventFilter(func(json.RawMessage, json.RawMessage) (bool, error) { return true, nil })
	h := stepRouter(saver)
	token := signedFor(f, httpRun)
	f.Fuzz(func(t *testing.T, body []byte) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/sdk/v1/runs/"+httpRun+"/steps", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		saves, opens := db.take()
		if rec.Code >= http.StatusInternalServerError {
			t.Fatalf("%s: a body answered %d: %s", row, rec.Code, rec.Body.String())
		}
		if rec.Code != http.StatusOK && (len(saves) > 0 || len(opens) > 0) {
			t.Fatalf("%s: a refused save reached the store", row)
		}
		checkStored(t, row, saves, opens)
	})
}

// signedFor is a call token of the run of the HTTP tests, for a fuzz target.
func signedFor(f *testing.F, runID string) string {
	f.Helper()
	now := time.Now()
	token := CallToken{ProjectID: httpProject, EnvironmentID: "env"}
	token.Subject, token.Attempt, token.Claim = runID, 1, 3
	signed, err := SignCallToken(httpKey, token, now, now.Add(time.Hour))
	if err != nil {
		f.Fatal(err)
	}
	return signed
}

// FuzzStreamSave is FuzzStepRoutesSave for a StepSave on a worker stream: bytes nobody checked as JSON.
func FuzzStreamSave(f *testing.F) {
	const row = "PROTO-035"
	for _, seed := range fuzzSaveSeeds {
		var req SaveRequest
		if json.Unmarshal([]byte(seed), &req) != nil {
			continue
		}
		msg := &workerv1.StepSave{RunId: httpRun, AssignmentId: uuid.NewString(), ClaimGeneration: 3}
		for i := range req.Steps {
			s := &req.Steps[i]
			msg.Steps = append(msg.Steps, &workerv1.StepWrite{
				Branch: s.Branch, Name: s.Name, Counter: int32(s.Counter), Type: s.Type, State: s.State,
				Attempt: int32(s.Attempt), ResultJson: s.Result, DecidedBy: s.DecidedBy,
			})
		}
		raw, err := proto.Marshal(msg)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
	f.Add([]byte{0x12, 0x03, 'a', 0x00, 0xff})
	db := &fuzzSaveStore{}
	saver := NewSaver(db)
	f.Fuzz(func(t *testing.T, raw []byte) {
		var msg workerv1.StepSave
		if err := proto.Unmarshal(raw, &msg); err != nil {
			return
		}
		reply := saver.SaveStreamSteps(context.Background(), "worker", httpProject, "env", httpRun, &msg)
		saves, opens := db.take()
		if reply.GetError().GetCode() == CodeInternal {
			t.Fatalf("%s: a StepSave failed inside the server: %s", row, reply.GetError().GetMessage())
		}
		if reply.GetError() != nil && (len(saves) > 0 || len(opens) > 0) {
			t.Fatalf("%s: a refused save reached the store", row)
		}
		checkStored(t, row, saves, opens)
	})
}

var fuzzOutcomeSeeds = []string{
	`{"protocol":"1.0","outcome":"completed","met":2,"output":{"ok":true}}`,
	`{"protocol":"1.0","outcome":"completed","met":0,"output_ref":{"key":"k","size":1,"sha256":"` + strings.Repeat("ab", 32) + `"}}`,
	`{"protocol":"1.0","outcome":"failed","met":1,"error":{"type":"card_declined","message":"no","retry":false,"data":{"a":1}}}`,
	`{"protocol":"1.0","outcome":"failed","met":1,"step":"` + strings.Repeat("0", 32) + `","error":{"message":"x"}}`,
	`{"protocol":"1.0","outcome":"waiting","met":1,"blocked":["` + strings.Repeat("a", 32) + `"]}`,
	`{"protocol":"1.0","outcome":"continue","met":3}`,
	`{"protocol":"1.0","outcome":"code_changed","message":"renamed"}`,
	`{"protocol":"1.0","outcome":"stopped","message":"a\u0000b"}`,
	`{"protocol":"1.0","outcome":"version_gone","code_version":"v2"}`,
	`{"protocol":"1.0","outcome":"completed","outcome":"failed","met":1}`,
	`{"protocol":"1.0","outcome":"failed","met":1,"error":{"type":"t","message":"\u0000","retry":false,"data":"\ud800"}}`,
	`{"protocol":"1.0","outcome":"completed","met":1,"output":1e999999}`,
}

// FuzzParseOutcome reads any answer of serve() as an outcome. An accepted one reads the same after it is written
// again, its output fits a json column, and the typed error it ends a run with fits declared_error.
func FuzzParseOutcome(f *testing.F) {
	const row = "PROTO-040"
	for _, seed := range fuzzOutcomeSeeds {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		out, err := ParseOutcome(body)
		if err != nil {
			return
		}
		if !jsonStorable(out.Output) {
			t.Fatalf("%s: an accepted output is no JSON a json column takes: %q", row, out.Output)
		}
		if declared := declaredOf(out.Error); declared != nil {
			encoded, err := json.Marshal(declared)
			if err != nil || !jsonbStorable(encoded) {
				t.Fatalf("%s: a declared error declared_error cannot hold: %s", row, encoded)
			}
		}
		again, err := json.Marshal(out)
		if err != nil {
			t.Fatalf("%s: an accepted outcome cannot be written: %v", row, err)
		}
		if _, err := ParseOutcome(again); err != nil {
			t.Fatalf("%s: an accepted outcome written again is refused: %v (%s)", row, err, again)
		}
	})
}

// FuzzParseRefusal reads any answer of serve() that ran no code.
func FuzzParseRefusal(f *testing.F) {
	const row = "PROTO-040"
	for _, seed := range []string{
		`{"protocol":"1.0","refusal":"invalid_signature"}`,
		`{"protocol":"1.0","refusal":"version_gone","code_version":"v2"}`,
		`{"protocol":"1.0","refusal":"protocol_unsupported","minimum_version":"1.0","maximum_version":"1.0"}`,
		`{"refusal":"unknown"}`, `{"refusal":"version_gone"}`, `null`, `[]`,
	} {
		f.Add([]byte(seed))
	}
	known := map[string]bool{
		RefusalInvalidSignature: true, RefusalStaleSignature: true, RefusalInvalidCall: true, RefusalProtocolUnsupported: true,
		RefusalUnknownWorkflow: true, RefusalDuplicateCall: true, RefusalVersionGone: true,
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		refusal, err := ParseRefusal(body)
		if err != nil {
			return
		}
		if !known[refusal.Refusal] {
			t.Fatalf("%s: an unknown refusal %q is accepted", row, refusal.Refusal)
		}
		if refusal.Refusal == RefusalVersionGone && refusal.CodeVersion == "" {
			t.Fatalf("%s: version_gone without a code version is accepted", row)
		}
	})
}

// FuzzReadAnswer reads any HTTP answer of serve(). Each ends the call one way: an outcome, a refusal, or a failure
// whose text the store keeps.
func FuzzReadAnswer(f *testing.F) {
	const row = "PROTO-040"
	for _, seed := range fuzzOutcomeSeeds {
		f.Add(200, false, []byte(seed))
	}
	f.Add(409, true, []byte(`{"protocol":"1.0","refusal":"duplicate_call"}`))
	f.Add(500, false, []byte("oops \x00 \xff"))
	f.Add(429, false, []byte(strings.Repeat("x", MaxOutcomeBytes+2)))
	f.Fuzz(func(t *testing.T, status int, refusal bool, body []byte) {
		if status < 100 || status > 999 {
			return
		}
		resp := &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body))}
		if refusal {
			resp.Header.Set(HeaderRefusal, "1")
		}
		end := ReadAnswer(resp)
		ways := 0
		for _, set := range []bool{end.Outcome != nil, end.Refusal != nil, end.Failure != nil} {
			if set {
				ways++
			}
		}
		if ways != 1 {
			t.Fatalf("%s: an answer ended the call %d ways: %+v", row, ways, end)
		}
		if end.Failure != nil && !utf8.ValidString(end.Failure.Error()) {
			t.Fatalf("%s: the failure of a call is no UTF-8: %q", row, end.Failure.Error())
		}
	})
}

// FuzzParseCallToken reads any bearer token of the step routes. Only a token signed with the key, for a call, and
// not expired is accepted, and it carries the claims it was signed with.
func FuzzParseCallToken(f *testing.F) {
	const row = "SEC-057"
	now := time.Now()
	signed := CallToken{ProjectID: httpProject, EnvironmentID: "env", MaxSteps: 10, Cleanup: true}
	signed.Subject, signed.Attempt, signed.Claim = httpRun, 2, 7
	good, err := SignCallToken(httpKey, signed, now, now.Add(time.Hour))
	if err != nil {
		f.Fatal(err)
	}
	expired, err := SignCallToken(httpKey, signed, now.Add(-2*time.Hour), now.Add(-time.Hour))
	if err != nil {
		f.Fatal(err)
	}
	other, err := SignCallToken("another key of 32 bytes or more!!", signed, now, now.Add(time.Hour))
	if err != nil {
		f.Fatal(err)
	}
	for _, seed := range []string{good, expired, other, "", "a.b.c", good[:len(good)-2], strings.ToUpper(good)} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		token, err := ParseCallToken(httpKey, raw, func() time.Time { return now })
		if err != nil {
			return
		}
		if raw == expired || raw == other {
			t.Fatalf("%s: an expired token or one of another key is accepted", row)
		}
		if token.Caller() != signed.Caller() {
			t.Fatalf("%s: an accepted token carries other claims: %+v", row, token.Caller())
		}
	})
}

// FuzzCheckProtocolHeader reads any Strait-Protocol header: only 1.0 and none are admitted.
func FuzzCheckProtocolHeader(f *testing.F) {
	const row = "PROTO-039"
	for _, seed := range []string{"", "1.0", "1.1", "2.0", "0.9", "1", "1.0.0", "x.y", "-1.0", "01.00", "99999999999999999999.0"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, version string) {
		perr := CheckProtocolHeader(version)
		if (perr == nil) != (version == "" || version == ProtocolVersion) {
			t.Fatalf("%s: version %q admitted is %v", row, version, perr == nil)
		}
		if perr != nil && perr.Status() >= http.StatusInternalServerError {
			t.Fatalf("%s: version %q answered %d", row, version, perr.Status())
		}
	})
}

// FuzzSelectBranches checks any branches of a select step, and reads those it accepts as the opening of it does.
func FuzzSelectBranches(f *testing.F) {
	const row = "PROTO-035"
	for _, seed := range []string{
		`{"a":{"ms":1},"b":{"event":"e","timeout_ms":5}}`,
		`{"a":{"invoke":{"kind":"job","slug":"s"},"input":{"x":1}}}`,
		`{"a":{"until":"2030-01-01T00:00:00Z"},"a":{"ms":1}}`,
		`{"\u0000":{"ms":1}}`, `{"a":{"event":"e","filter":{"k":"\ud800"}}}`, `{}`, `[]`, `[[[[`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if checkWaitSave(selectSave(string(raw))) != nil {
			return
		}
		branches, err := selectBranches(raw, "branches")
		if err != nil {
			t.Fatalf("%s: accepted branches cannot be read: %v", row, err)
		}
		labels := map[string]bool{}
		for _, b := range branches {
			if labels[b.label] {
				t.Fatalf("%s: two branches labelled %q are accepted", row, b.label)
			}
			labels[b.label] = true
			spec, err := parseWait("", b.raw, "wait")
			if err != nil {
				t.Fatalf("%s: the accepted wait of %q cannot be read: %v", row, b.label, err)
			}
			if !textStorable(b.label) || !textStorable(spec.EventKey) {
				t.Fatalf("%s: a branch label %q or its event cannot be stored", row, b.label)
			}
		}
	})
}

// FuzzBranchPath builds a branch path from any parts and reads its groups back.
func FuzzBranchPath(f *testing.F) {
	const row = "PROTO-035"
	f.Add("", "group", 0, "label")
	f.Add("all:g:1:a", "race:/x", 3, "b/c:d")
	f.Add("", "\x00", -1, "\xff")
	f.Fuzz(func(t *testing.T, parent, group string, counter int, label string) {
		// Code names a group and a label with text: an empty one or one with a control character is refused.
		if counter < 0 || group == "" || label == "" || hasControl(group) || hasControl(label) {
			return
		}
		groups, err := BranchGroups(parent)
		if err != nil {
			return
		}
		child := ChildBranch(parent, group, counter, label)
		if !utf8.ValidString(child) || len(child) > MaxBranchBytes {
			return
		}
		got, err := BranchGroups(child)
		if err != nil {
			t.Fatalf("%s: a branch built from a path that reads is refused: %v", row, err)
		}
		if len(got) != len(groups)+1 {
			t.Fatalf("%s: a child of %d groups reads as %d", row, len(groups), len(got))
		}
	})
}
