package workflowclient

import (
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWorkflowClientStepKeyVectors runs step-keys.json against the key, branch path and name
// rules of this client.
func TestWorkflowClientStepKeyVectors(t *testing.T) {
	t.Parallel()
	var file struct {
		RunIdempotencyKey string `json:"run_idempotency_key"`
		Keys              []struct {
			Name           string `json:"name"`
			Branch         string `json:"branch"`
			Step           string `json:"step"`
			Counter        int    `json:"counter"`
			Hashed         string `json:"hashed"`
			Key            string `json:"key"`
			IdempotencyKey string `json:"idempotency_key"`
		} `json:"keys"`
		Branches []struct {
			Parent  string `json:"parent"`
			Group   string `json:"group"`
			Counter int    `json:"counter"`
			Label   string `json:"label"`
			Branch  string `json:"branch"`
		} `json:"branches"`
		InvalidNames []struct {
			Why  string `json:"why"`
			Step string `json:"step"`
		} `json:"invalid_names"`
	}
	loadVectors(t, "step-keys.json", &file)
	require.NotEmpty(t, file.Keys)
	cs := &callState{call: &Call{IdempotencyKey: file.RunIdempotencyKey}}
	for _, c := range file.Keys {
		id := stepID{branch: c.Branch, name: c.Step, counter: c.Counter}
		assert.Equal(t, c.Hashed, hex.EncodeToString(id.hashed()), c.Name)
		assert.Equal(t, c.Key, Key(c.Branch, c.Step, c.Counter), c.Name)
		assert.Equal(t, c.IdempotencyKey, cs.stepKey(id), c.Name)
		assert.True(t, validName(c.Step), c.Name)
	}
	for _, c := range file.Branches {
		group := stepID{branch: c.Parent, name: c.Group, counter: c.Counter}
		assert.Equal(t, c.Branch, group.groupPath()+escapePath(c.Label), c.Branch)
	}
	for _, c := range file.InvalidNames {
		assert.False(t, validName(c.Step), c.Why)
	}
}

// TestWorkflowClientSignatureVectors_SEC051_DUR096_DISP147 runs signatures.json through serve():
// a call runs only with a fresh signature of its exact bytes, and 300 s of skew either way pass.
func TestWorkflowClientSignatureVectors_SEC051_DUR096_DISP147(t *testing.T) {
	t.Parallel()
	var file struct {
		Body  string `json:"body"`
		Cases []struct {
			Name    string `json:"name"`
			Now     int64  `json:"now"`
			Secrets []struct {
				Secret string `json:"secret"`
			} `json:"secrets"`
			Headers map[string]string `json:"headers"`
			Body    *string           `json:"body"`
			Want    string            `json:"want"`
		} `json:"cases"`
	}
	loadVectors(t, "signatures.json", &file)
	require.NotEmpty(t, file.Cases)
	for _, c := range file.Cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			body := file.Body
			if c.Body != nil {
				body = *c.Body
			}
			secrets := make([]string, len(c.Secrets))
			for i, s := range c.Secrets {
				secrets[i] = s.Secret
			}
			var runs atomic.Int32
			handler := NewHandler(Options{
				Secrets:     secrets,
				API:         "http://127.0.0.1:1",
				CodeVersion: "2026-12-14.1",
				Now:         func() time.Time { return time.Unix(c.Now, 0) },
				Workflows: map[string]Workflow{"checkout": func(*Context, jsontext.Value) (any, error) {
					runs.Add(1)
					return map[string]bool{"ok": true}, nil
				}},
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
			for name, value := range c.Headers {
				req.Header.Set(name, value)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if c.Want == "ok" {
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				assert.Equal(t, int32(1), runs.Load())
				return
			}
			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Equal(t, c.Want, rec.Header().Get(headerRefusal))
			assert.Zero(t, runs.Load(), "no customer code runs before the checks pass")
		})
	}
}

// memTransport is a Transport in memory: answer decides each save.
type memTransport struct {
	answer func(n int, body []byte) (int, []byte)

	mu       sync.Mutex
	requests [][]byte
	inFlight int
	most     int
	pages    func(query url.Values) *Page
}

func (m *memTransport) Save(ctx context.Context, body []byte) (status int, answer []byte, err error) {
	m.mu.Lock()
	m.requests = append(m.requests, body)
	n := len(m.requests)
	m.inFlight++
	m.most = max(m.most, m.inFlight)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.inFlight--
		m.mu.Unlock()
	}()
	status, answer = m.answer(n, body)
	return status, answer, ctx.Err()
}

func (m *memTransport) Steps(_ context.Context, query url.Values) (*Page, error) {
	if m.pages == nil {
		return &Page{}, nil
	}
	return m.pages(query), nil
}

func (m *memTransport) Upload(context.Context, []byte) (*ValueRef, error) {
	return nil, &statusError{status: http.StatusNotImplemented}
}

func (m *memTransport) Download(context.Context, *ValueRef) ([]byte, error) {
	return nil, &statusError{status: http.StatusNotFound}
}

func (m *memTransport) saved() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]byte{}, m.requests...)
}

// savedAll answers every save as saved and fresh, in the state it was sent.
func savedAll(_ int, body []byte) (status int, answer []byte) {
	var request SaveRequest
	if err := decode(body, &request); err != nil {
		return http.StatusBadRequest, errorJSON("bad_request")
	}
	reply := SaveReply{Saved: make([]SavedStep, len(request.Steps))}
	for i := range request.Steps {
		reply.Saved[i] = SavedStep{Fresh: true, State: request.Steps[i].State}
	}
	out, _ := encode(&reply)
	return http.StatusOK, out
}

func testCall(journal ...Row) *Call {
	steps := len(journal)
	if journal == nil {
		journal = []Row{}
	}
	return &Call{
		Protocol: Version, RunID: "run_test", Workflow: "flow", CodeVersion: "v1", Claim: 1, Attempt: 1,
		IdempotencyKey: "ik_test", BudgetMS: 20_000, TimeoutMS: 60_000, Journal: journal, Steps: steps,
		Limits: CallLimits{InlineBytes: 32 << 10, Steps: 1000, Branches: 200},
	}
}

// TestWorkflowClientReplayVectors runs replay.json: the client walks the code over the journal and
// finds changed code before it starts new work.
func TestWorkflowClientReplayVectors(t *testing.T) {
	t.Parallel()
	type entry struct {
		Name    string `json:"name"`
		Type    string `json:"type"`
		Branch  string `json:"branch"`
		Counter int    `json:"counter"`
	}
	var file struct {
		Cases []struct {
			Name    string  `json:"name"`
			Code    []entry `json:"code"`
			Journal []Row   `json:"journal"`
			Want    string  `json:"want"`
			Met     int     `json:"met"`
		} `json:"cases"`
	}
	loadVectors(t, "replay.json", &file)
	require.NotEmpty(t, file.Cases)
	noop := func(context.Context, StepInfo) (any, error) { return 1, nil }
	stepOf := func(c *Context, e entry) error {
		switch e.Type {
		case typeRun:
			_, err := c.Run(e.Name, noop)
			return err
		case typeSleep:
			return c.Sleep(e.Name, time.Hour)
		case typeRace:
			_, _, err := c.Race(e.Name, []Branch{{Label: "eu", Run: func(*Context) (any, error) { return 1, nil }}})
			return err
		}
		t.Fatalf("no step for type %s", e.Type)
		return nil
	}
	for _, tc := range file.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			workflow := func(c *Context, _ jsontext.Value) (any, error) {
				// Entries with a branch are the branches of one race, named by the first part.
				var plain []entry
				labels, byLabel := []string{}, map[string][]entry{}
				group := ""
				for _, e := range tc.Code {
					if e.Branch == "" {
						plain = append(plain, e)
						continue
					}
					parts := strings.Split(e.Branch, ":")
					group = parts[0]
					if _, ok := byLabel[parts[2]]; !ok {
						labels = append(labels, parts[2])
					}
					byLabel[parts[2]] = append(byLabel[parts[2]], e)
				}
				if group != "" {
					branches := make([]Branch, len(labels))
					for i, label := range labels {
						entries := byLabel[label]
						branches[i] = Branch{Label: label, Run: func(c *Context) (any, error) {
							for _, e := range entries {
								if err := stepOf(c, e); err != nil {
									return nil, err
								}
							}
							return 1, nil
						}}
					}
					if _, _, err := c.Race(group, branches); err != nil {
						return nil, err
					}
				}
				for _, e := range plain {
					if err := stepOf(c, e); err != nil {
						return nil, err
					}
				}
				return 1, nil
			}
			transport := &memTransport{answer: func(int, []byte) (int, []byte) {
				return http.StatusGone, errorJSON("run_ended")
			}}
			call := testCall(tc.Journal...)
			outcome := Execute(t.Context(), call, workflow, Env{Transport: transport}, time.Now())
			switch tc.Want {
			case "new_work":
				saves := transport.saved()
				require.NotEmpty(t, saves, "the client starts new work")
				var first SaveRequest
				require.NoError(t, decode(saves[0], &first))
				require.NotNil(t, first.Met)
				assert.Equal(t, tc.Met, *first.Met)
			case "blocked":
				assert.Equal(t, OutcomeWaiting, outcome.Outcome)
				assert.Equal(t, tc.Met, *outcome.Met)
			case "end":
				assert.Equal(t, OutcomeCompleted, outcome.Outcome)
				assert.Equal(t, tc.Met, *outcome.Met)
			case "code_changed":
				assert.Equal(t, OutcomeCodeChanged, outcome.Outcome)
				assert.Equal(t, tc.Met, *outcome.Met)
				assert.Empty(t, transport.saved(), "nothing is saved when the code changed")
			default:
				t.Fatalf("unknown want %s", tc.Want)
			}
		})
	}
}

// TestWorkflowClientLimitsMatchLimitsJSON keeps the constants of the client equal to limits.json.
func TestWorkflowClientLimitsMatchLimitsJSON(t *testing.T) {
	t.Parallel()
	var file struct {
		Limits map[string]struct {
			Value int64 `json:"value"`
		} `json:"limits"`
	}
	loadVectors(t, "../../limits.json", &file)
	want := map[string]int64{
		"inline_bytes_max":         maxInlineBytes,
		"value_bytes":              maxValueBytes,
		"error_bytes":              maxErrorBytes,
		"save_request_bytes":       maxSaveBytes,
		"save_request_steps":       maxSaveSteps,
		"saves_in_flight":          maxSavesInFlight,
		"call_bytes":               maxCallBytes,
		"branches_max":             maxBranches,
		"name_characters":          maxNameRunes,
		"branch_path_bytes":        maxBranchBytes,
		"event_key_characters":     maxEventKeyRunes,
		"code_version_characters":  maxCodeVersionBytes,
		"json_depth":               maxJSONDepth,
		"wait_ms":                  maxWait.Milliseconds(),
		"signature_window_seconds": int64(signatureWindow / time.Second),
		"duplicate_memory_seconds": int64(claimMemory / time.Second),
		"save_retry_first_ms":      saveRetryFirst.Milliseconds(),
		"save_retry_most_ms":       saveRetryMost.Milliseconds(),
		"save_answer_timeout_ms":   saveAnswerTimeout.Milliseconds(),
	}
	for name, value := range want {
		limit, ok := file.Limits[name]
		require.True(t, ok, name)
		assert.Equal(t, limit.Value, value, name)
	}
}

// TestWorkflowClientErrorCodesMatchErrorsJSON checks that the client does with each answer to a
// save what errors.json says, and refuses with the statuses it lists.
func TestWorkflowClientErrorCodesMatchErrorsJSON(t *testing.T) {
	t.Parallel()
	var file struct {
		Save []struct {
			Code   string `json:"code"`
			Status int    `json:"status"`
			Client string `json:"client"`
		} `json:"save"`
		Refusals []struct {
			Code   string `json:"code"`
			Status int    `json:"status"`
		} `json:"refusals"`
		Types []struct {
			Type string `json:"type"`
		} `json:"types"`
	}
	loadVectors(t, "../../errors.json", &file)
	describe := func(a saveAction) string {
		switch a.kind {
		case actionDone:
			return "done"
		case actionSendAgain:
			return "send the same save again"
		case actionUploadAgain:
			return "upload the value again and save again, once; then end failed: strait.value_unavailable"
		case actionEnd:
		}
		if a.outcome.Outcome == OutcomeFailed {
			return "end failed: " + a.outcome.Error.Type
		}
		return "end " + a.outcome.Outcome
	}
	require.NotEmpty(t, file.Save)
	for _, c := range file.Save {
		assert.Equal(t, c.Client, describe(saveActionOf(c.Status, errorJSON(c.Code))), c.Code)
	}
	unknown := map[int]string{
		401: "end stopped", 403: "end stopped", 404: "end stopped", 409: "end stopped", 410: "end stopped",
		408: "send the same save again", 425: "send the same save again", 429: "send the same save again",
		500: "send the same save again", 502: "send the same save again", 503: "send the same save again",
		400: "end failed: " + TypeProtocolError, 418: "end failed: " + TypeProtocolError, 422: "end failed: " + TypeProtocolError,
	}
	for status, want := range unknown {
		assert.Equal(t, want, describe(saveActionOf(status, errorJSON("not_a_code"))), strconv.Itoa(status))
	}
	require.Len(t, refusalStatus, len(file.Refusals))
	for _, r := range file.Refusals {
		assert.Equal(t, r.Status, refusalStatus[r.Code], r.Code)
	}
	types := []string{
		TypeBranchCanceled, TypeTargetNotFound, TypeDepthExceeded, TypeQuotaExceeded, TypeWaitTooLong, TypeChildFailed,
		TypeValueTooLarge, TypeValueLimit, TypeValueUnavailable, TypeNotJSON, TypeInvalidStep, TypeTooManySteps,
		TypeUnsupportedStepType, TypeProtocolError, TypeCleanupFailed,
	}
	listed := make([]string, len(file.Types))
	for i, ty := range file.Types {
		listed[i] = ty.Type
	}
	assert.ElementsMatch(t, listed, types)
}
