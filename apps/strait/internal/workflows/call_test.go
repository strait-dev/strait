package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

type signatureVectors struct {
	Body  string `json:"body"`
	Cases []struct {
		Name    string `json:"name"`
		Now     int64  `json:"now"`
		Body    string `json:"body"`
		Secrets []struct {
			Secret string `json:"secret"`
		} `json:"secrets"`
		Headers map[string]string `json:"headers"`
		Want    string            `json:"want"`
	} `json:"cases"`
}

func readSignatureVectors(t *testing.T) signatureVectors {
	t.Helper()
	raw, err := os.ReadFile("../../protocol/workflow/v1/testdata/vectors/signatures.json")
	require.NoError(t, err)
	var v signatureVectors
	require.NoError(t, json.Unmarshal(raw, &v))
	return v
}

// The signed call carries the run id, the timestamp, the signature over both and the body, and during a rotation
// a second signature with the old secret; the deadline header is a copy of the body. The signatures are those of
// the protocol vectors, so a client that checks the vectors accepts what Strait sends (PROTO-039, WFL-163).
func TestNewCallRequest_SignedEnvelope_PROTO039_WFL163(t *testing.T) {
	t.Parallel()
	vectors := readSignatureVectors(t)
	var rotation, deadline *struct {
		body    string
		now     int64
		headers map[string]string
	}
	for _, c := range vectors.Cases {
		entry := &struct {
			body    string
			now     int64
			headers map[string]string
		}{body: c.Body, now: c.Now, headers: c.Headers}
		if entry.body == "" {
			entry.body = vectors.Body
		}
		switch c.Name {
		case "rotation: the handler has the new secret":
			rotation = entry
		case "the deadline header is a copy of the body":
			deadline = entry
		}
	}
	require.NotNil(t, rotation)
	require.NotNil(t, deadline)

	id, err := domain.ParseID(domain.IDPrefixRun, rotation.headers[HeaderRunID])
	require.NoError(t, err)
	run := &store.WorkflowCallRun{RunID: id.String(), IdempotencyKey: "ik_5f0c2d6b8e1a4f7390bd21c6a8e4d713"}
	secrets := store.WorkflowSigningSecrets{
		URL:      "https://example.com/api/strait",
		Current:  straitcrypto.NewSecret([]byte("whsec_test_current_0123456789abcdef")),
		Previous: straitcrypto.NewSecret([]byte("whsec_test_previous_0123456789abcde")),
	}
	req, err := NewCallRequest(t.Context(), secrets, []byte(rotation.body), run, "token", time.Unix(rotation.now, 0))
	require.NoError(t, err)
	for _, name := range []string{HeaderRunID, HeaderTimestamp, HeaderSignature, HeaderSignaturePrevious} {
		assert.Equal(t, rotation.headers[name], req.Header.Get(name), name)
	}
	assert.Equal(t, ContentTypeCall, req.Header.Get("Content-Type"))
	assert.Equal(t, run.IdempotencyKey, req.Header.Get(HeaderIdempotencyKey))
	assert.Equal(t, "token", req.Header.Get(HeaderRunToken))
	assert.Empty(t, req.Header.Get(HeaderDeadline), "no deadline, no header")

	at, err := time.Parse(deadlineFormat, deadline.headers[HeaderDeadline])
	require.NoError(t, err)
	run.DeadlineAt = &at
	secrets.Previous = straitcrypto.Secret{}
	req, err = NewCallRequest(t.Context(), secrets, []byte(deadline.body), run, "token", time.Unix(deadline.now, 0))
	require.NoError(t, err)
	assert.Equal(t, deadline.headers[HeaderSignature], req.Header.Get(HeaderSignature))
	assert.Equal(t, deadline.headers[HeaderDeadline], req.Header.Get(HeaderDeadline))
	assert.Empty(t, req.Header.Get(HeaderSignaturePrevious))

	_, err = NewCallRequest(t.Context(), store.WorkflowSigningSecrets{URL: secrets.URL}, nil, run, "token", time.Now())
	require.Error(t, err, "a call is never sent unsigned")
}

// The token of a call names the run, the claim and its tenant, and nothing else passes for one: not a job run
// token, not a token signed with another key, not an expired one.
func TestCallToken(t *testing.T) {
	t.Parallel()
	now := time.Now()
	clock := func() time.Time { return now }
	signed, err := SignCallToken("key", CallToken{
		Subject: "run", Attempt: 2, Claim: 5,
		ProjectID: "p", EnvironmentID: "e", MaxSteps: 1000,
	}, now, now.Add(time.Minute))
	require.NoError(t, err)

	token, err := ParseCallToken("key", signed, clock)
	require.NoError(t, err)
	assert.Equal(t, Caller{RunID: "run", ProjectID: "p", EnvironmentID: "e", Attempt: 2, Claim: 5, MaxSteps: 1000}, token.Caller())

	// The token of a call is a run token as the other SDK routes read it.
	claims, err := straitcrypto.ParseRunToken("key", signed, clock)
	require.NoError(t, err)
	assert.Equal(t, int64(5), claims.Claim)

	_, err = ParseCallToken("other", signed, clock)
	require.Error(t, err)
	_, err = ParseCallToken("key", signed, func() time.Time { return now.Add(2 * time.Minute) })
	require.Error(t, err)
	job, err := straitcrypto.SignRunToken("key", straitcrypto.RunTokenClaims{Subject: "run", Attempt: 1, Claim: 1}, now.Add(time.Minute))
	require.NoError(t, err)
	_, err = ParseCallToken("key", job, clock)
	require.ErrorIs(t, err, errNotCallToken)
}

func answer(status int, header http.Header, body string) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}

// readAnswer reads an answer as the engine does, and closes it as the engine does.
func readAnswer(status int, header http.Header, body string) CallEnd {
	resp := answer(status, header, body)
	defer resp.Body.Close()
	return ReadAnswer(resp)
}

// The answer of serve() is an outcome, a refusal when it says so in its header, or a failed call; an answer
// larger than an outcome may be fails the call without being kept (DISP-144: one call, one short answer).
func TestReadAnswer_DISP144(t *testing.T) {
	t.Parallel()
	end := readAnswer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`)
	require.NotNil(t, end.Outcome)
	assert.Equal(t, OutcomeContinue, end.Outcome.Outcome)

	end = readAnswer(http.StatusUnauthorized, http.Header{HeaderRefusal: {"invalid_signature"}}, `{"protocol":"1.0","refusal":"invalid_signature"}`)
	require.NotNil(t, end.Refusal)

	end = readAnswer(http.StatusBadGateway, nil, "bad gateway")
	require.Error(t, end.Failure)
	assert.Equal(t, domain.FailureReasonUnreachable, end.FailureReason)

	end = readAnswer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"completed","met":1,"output":"`+strings.Repeat("a", MaxOutcomeBytes)+`"}`)
	require.Error(t, end.Failure)
	assert.Nil(t, end.Outcome)
}

// A run more invokes deep than the limit, or with an input larger than a row holds, ends without a call.
func TestCheckLimits_DepthAndInput(t *testing.T) {
	t.Parallel()
	assert.Nil(t, CheckLimits(&store.WorkflowCallRun{LineageDepth: MaxInvokeDepth, Payload: json.RawMessage(`{}`)}))
	deep := CheckLimits(&store.WorkflowCallRun{LineageDepth: MaxInvokeDepth + 1})
	require.NotNil(t, deep)
	assert.Equal(t, domain.RunStateFailed, deep.To)
	big := CheckLimits(&store.WorkflowCallRun{Payload: json.RawMessage(`"` + strings.Repeat("a", MaxInlineResult) + `"`)})
	require.NotNil(t, big)
	assert.Equal(t, domain.FailureReasonNonRetryable, big.Reason)
}

// The budget and the timeout default by transport, a version may set them, and the budget never outlasts the
// timeout or the deadline of the run.
func TestDurations(t *testing.T) {
	t.Parallel()
	budget, timeout := Durations(&store.WorkflowCallRun{Mode: domain.ExecutionModeHTTP})
	assert.Equal(t, DefaultHTTPBudget, budget)
	assert.Equal(t, DefaultHTTPTimeout, timeout)
	budget, timeout = Durations(&store.WorkflowCallRun{Mode: domain.ExecutionModeWorker})
	assert.Equal(t, DefaultWorkerBudget, budget)
	assert.Equal(t, DefaultWorkerTimeout, timeout)
	budget, _ = Durations(&store.WorkflowCallRun{Budget: time.Hour, Timeout: time.Minute})
	assert.Equal(t, time.Minute, budget)
	soon := time.Now().Add(5 * time.Second)
	budget, timeout = Durations(&store.WorkflowCallRun{DeadlineAt: &soon})
	assert.LessOrEqual(t, timeout, 5*time.Second)
	assert.LessOrEqual(t, budget, timeout)
}

type fakeCallStore struct {
	run     store.WorkflowCallRun
	secrets store.WorkflowSigningSecrets
	ended   []store.WorkflowCallMove
}

func (f *fakeCallStore) GetWorkflowCallRun(context.Context, string) (*store.WorkflowCallRun, error) {
	run := f.run
	return &run, nil
}

func (f *fakeCallStore) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{}, nil
}

func (f *fakeCallStore) OpenWorkflowEndpoint(context.Context, store.TenantScope, string) (store.WorkflowSigningSecrets, error) {
	return f.secrets, nil
}

func (f *fakeCallStore) EndWorkflowCall(_ context.Context, _ store.ProjectScope, _ store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	move := decide(store.WorkflowCallState{State: domain.RunStateRunning, Held: true, Attempt: 1, MaxAttempts: 3, Saved: true})
	f.ended = append(f.ended, move)
	return move, nil
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// One call of a run: the body names the run by its public id with its claim, attempt, budget and limits, the run
// token lets the client save for that claim only, and the outcome ends the call.
func TestEngineRunCall(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	db := &fakeCallStore{
		run: store.WorkflowCallRun{
			RunID: runID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", EnvironmentID: "env", Workflow: "checkout",
			CodeVersion: "v1", State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4, IdempotencyKey: "ik",
			Payload: json.RawMessage(`{"order":1}`), Mode: domain.ExecutionModeHTTP, EndpointID: "ep",
		},
		secrets: store.WorkflowSigningSecrets{URL: "https://example.com/api/strait", Current: straitcrypto.NewSecret([]byte("whsec_x"))},
	}
	var sent CallBody
	var token string
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &sent)
		token = r.Header.Get(HeaderRunToken)
		return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`), nil
	})}
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: client})
	require.NoError(t, err)

	move, err := engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, move.To)
	assert.True(t, strings.HasPrefix(sent.RunID, "run_"))
	assert.Equal(t, int64(4), sent.Claim)
	assert.Equal(t, InlineBytes, sent.Limits.InlineBytes)
	assert.True(t, bytes.Equal([]byte(`{"order":1}`), sent.Input))
	parsed, err := ParseCallToken("key", token, time.Now)
	require.NoError(t, err)
	caller := parsed.Caller()
	caller.Traceparent = "" // A test that records spans may run beside this one.
	assert.Equal(t, Caller{RunID: runID, ProjectID: db.run.ProjectID, EnvironmentID: "env", Attempt: 1, Claim: 4, MaxSteps: DefaultMaxSteps}, caller)

	// A claim that is not the run's any more makes no call.
	move, err = engine.RunCall(t.Context(), runID, 3)
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowCallMove{}, move)
	assert.Len(t, db.ended, 1)

	_, err = NewEngine(db, EngineConfig{RunTokenKey: "key", Client: &http.Client{}})
	require.ErrorIs(t, err, errNoTransport, "a client without its own transport has no SSRF guard")
}

// openerCallStore is fakeCallStore with the one read of a call's open, as *store.Queries has it. The reads apart
// fail, so a call that makes them fails the test.
type openerCallStore struct {
	fakeCallStore

	opens       int
	endpointErr error
	journal     store.JournalPage
}

func (f *openerCallStore) OpenWorkflowCall(_ context.Context, _ string, maxBytes int) (*store.WorkflowCallOpen, error) {
	f.opens++
	if maxBytes != MaxJournalBytes {
		return nil, errors.New("the open must cut the journal at MaxJournalBytes")
	}
	run := f.run
	return &store.WorkflowCallOpen{Run: &run, Endpoint: f.secrets, EndpointErr: f.endpointErr, Journal: f.journal}, nil
}

func (f *openerCallStore) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{}, errors.New("the journal was read apart from the open")
}

func (f *openerCallStore) OpenWorkflowEndpoint(context.Context, store.TenantScope, string) (store.WorkflowSigningSecrets, error) {
	return store.WorkflowSigningSecrets{}, errors.New("the endpoint was read apart from the open")
}

// A call reads its run, its endpoint and its journal in the one read of its open, and sends what that read
// found. An endpoint the open did not find fails the call as a system error, as its read apart did.
func TestEngineRunCallOpensInOneRead(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	key := uuid.MustParse("0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a70")
	db := &openerCallStore{
		fakeCallStore: fakeCallStore{ //nolint:modernize // the embedded store is named so the fake reads as such
			run: store.WorkflowCallRun{
				RunID: runID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", Workflow: "checkout", CodeVersion: "v1",
				State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4, Mode: domain.ExecutionModeHTTP, EndpointID: "ep",
			},
			secrets: store.WorkflowSigningSecrets{URL: "https://example.com/api/strait", Current: straitcrypto.NewSecret([]byte("whsec_x"))},
		},
		journal: store.JournalPage{Rows: []store.JournalRow{{Key: key, Name: "charge", Type: "run", State: "completed", Result: json.RawMessage(`1`)}}, Total: 1},
	}
	var sent CallBody
	var calls int
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &sent)
		return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`), nil
	})}
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: client})
	require.NoError(t, err)

	move, err := engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateQueued, move.To)
	assert.Equal(t, 1, db.opens)
	assert.Equal(t, 1, calls)
	require.Len(t, sent.Journal, 1)
	assert.Equal(t, "charge", sent.Journal[0].Name)
	assert.Equal(t, 1, sent.Steps)

	db.endpointErr = store.ErrWorkflowNotFound
	move, err = engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	assert.Equal(t, 1, calls, "no request without an endpoint")
	require.Len(t, db.ended, 2)
	assert.Equal(t, domain.RunStateQueued, move.To, "a system error tries the call again")
}

// With ENDPOINT_REQUIRE_TLS on, a run whose endpoint is http fails for good without a request: the call would send
// the run token and the signature over plaintext. An https endpoint is still called.
func TestEngineRunCallRequiresTLS(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	db := &fakeCallStore{
		run: store.WorkflowCallRun{
			RunID: runID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", Workflow: "checkout", CodeVersion: "v1",
			State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4, Mode: domain.ExecutionModeHTTP, EndpointID: "ep",
		},
		secrets: store.WorkflowSigningSecrets{URL: "http://example.com/api/strait", Current: straitcrypto.NewSecret([]byte("whsec_x"))},
	}
	var calls int
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		calls++
		return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":1}`), nil
	})}
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: client, RequireTLS: true})
	require.NoError(t, err)

	move, err := engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	assert.Equal(t, 0, calls, "no request to an http endpoint")
	assert.Equal(t, domain.RunStateFailed, move.To)
	assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
	assert.Equal(t, errEndpointNotHTTPS, move.Error)

	db.secrets.URL = "https://example.com/api/strait"
	move, err = engine.RunCall(t.Context(), runID, 4)
	require.NoError(t, err)
	assert.Equal(t, 1, calls)
	assert.Equal(t, domain.RunStateQueued, move.To)
}
