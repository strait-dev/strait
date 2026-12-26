package workflowclient

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"strait/internal/crypto"
)

// The headers of a call, as Strait sends them.
const (
	headerRunID             = "X-Run-Id"
	headerTimestamp         = "X-Strait-Timestamp"
	headerSignature         = "X-Strait-Signature"
	headerSignaturePrevious = "X-Strait-Signature-Previous"
	headerRunToken          = "X-Run-Token"
	headerDeadline          = "Strait-Deadline"
	headerIdempotencyKey    = "Strait-Idempotency-Key"
	headerRefusal           = "Strait-Refusal"
	headerProtocol          = "Strait-Protocol"

	contentTypeOutcome = "application/vnd.strait.workflow-outcome+json"
	contentTypeJSON    = "application/json"
)

// The refusals of serve(). A refusal means that no customer code ran.
const (
	RefusalInvalidSignature    = "invalid_signature"
	RefusalStaleSignature      = "stale_signature"
	RefusalInvalidCall         = "invalid_call"
	RefusalProtocolUnsupported = "protocol_unsupported"
	RefusalUnknownWorkflow     = "unknown_workflow"
	RefusalDuplicateCall       = "duplicate_call"
	RefusalVersionGone         = "version_gone"
)

// refusalStatus is the HTTP status of each refusal, as errors.json lists it.
//
//nolint:gochecknoglobals // a constant table
var refusalStatus = map[string]int{
	RefusalInvalidSignature:    http.StatusUnauthorized,
	RefusalStaleSignature:      http.StatusUnauthorized,
	RefusalInvalidCall:         http.StatusBadRequest,
	RefusalProtocolUnsupported: http.StatusBadRequest,
	RefusalUnknownWorkflow:     http.StatusNotFound,
	RefusalDuplicateCall:       http.StatusConflict,
	RefusalVersionGone:         http.StatusGone,
}

// Options configure a Handler.
type Options struct {
	// Secrets are the signing secrets of the endpoint: the current one, and the previous one during
	// a rotation. A Handler without a secret refuses every call.
	Secrets []string
	// API is the address of the Strait API. The client takes it from here, never from a call.
	API string
	// HTTPClient talks to the Strait API. nil means a client of its own, whose transport keeps
	// Concurrency connections open to the API.
	HTTPClient *http.Client
	// Concurrency is how many requests to the API the handler expects at once: its calls and their
	// branches. It sizes the connections the client of its own keeps. 0 means DefaultConcurrency.
	Concurrency int
	// CodeVersion names the build that this handler runs.
	CodeVersion string
	// Workflows are the functions this handler serves, by name.
	Workflows map[string]Workflow
	// Now is the clock of the time window and the budget. nil means time.Now.
	Now func() time.Time
	// Describe is what a describe call is answered with. Nil lists each workflow by its slug, and no job.
	Describe *Description
}

// DefaultConcurrency is the Concurrency of a handler that names none.
const DefaultConcurrency = 64

// newAPIClient returns a client whose transport keeps up to concurrency idle connections to the API. The
// transport of net/http keeps 2 for each host, so a handler with more saves at once than that opened and
// closed a connection, with its TLS handshake, for most of them.
func newAPIClient(concurrency int) *http.Client {
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	// The timeouts are those of the default transport of net/http; a dial is bounded by the context of its request.
	// The API is the address of Options, never one from a call.
	return &http.Client{Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          concurrency,
		MaxIdleConnsPerHost:   concurrency,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}}
}

// Handler is serve(): it checks a call of Strait, runs the workflow, and answers with the outcome.
type Handler struct {
	secrets     []crypto.Secret
	api         string
	client      *http.Client
	codeVersion string
	workflows   map[string]Workflow
	now         func() time.Time
	claims      *claimSet
	describeAs  Description
}

var _ http.Handler = (*Handler)(nil)

// NewHandler returns serve() for opts.
func NewHandler(opts Options) *Handler {
	secrets := make([]crypto.Secret, 0, len(opts.Secrets))
	for _, secret := range opts.Secrets {
		if secret != "" {
			secrets = append(secrets, crypto.NewSecretString(secret))
		}
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	client := opts.HTTPClient
	if client == nil {
		client = newAPIClient(opts.Concurrency)
	}
	workflows := maps.Clone(opts.Workflows)
	return &Handler{
		secrets:     secrets,
		api:         strings.TrimRight(opts.API, "/"),
		client:      client,
		codeVersion: opts.CodeVersion,
		workflows:   workflows,
		now:         now,
		claims:      newClaimSet(claimMemorySize, claimMemory),
		describeAs:  cloneDescription(opts.Describe),
	}
}

// ServeHTTP checks the call in the order of the protocol, section 2, before any customer code runs. A describe call
// is checked as far as its signature and the kind of its run id, then answered with the description.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxCallBytes+1))
	if err != nil || len(body) > maxCallBytes {
		writeRefusal(w, &Refusal{Refusal: RefusalInvalidCall, Message: "the body of the call is too large or could not be read"})
		return
	}
	now := h.now()
	if refusal := h.verify(r.Header, body, now); refusal != "" {
		writeRefusal(w, &Refusal{Refusal: refusal})
		return
	}
	if refusal := checkCallKind(r.Header); refusal != nil {
		writeRefusal(w, refusal)
		return
	}
	if isDescribeCall(r.Header) {
		h.describe(w, body)
		return
	}
	call, refusal := h.parse(r.Header, body)
	if refusal != nil {
		writeRefusal(w, refusal)
		return
	}
	workflow, refusal := h.admit(&call, now)
	if refusal != nil {
		writeRefusal(w, refusal)
		return
	}
	env := Env{
		Transport: &HTTPTransport{API: h.api, Client: h.client, RunID: call.RunID, Token: r.Header.Get(headerRunToken)},
		Now:       h.now,
	}
	outcome := Execute(r.Context(), &call, workflow, env, now)
	writeOutcome(w, outcome)
}

// verify checks the time window and the signatures, steps 2 and 3. It returns the refusal, or "".
func (h *Handler) verify(header http.Header, body []byte, now time.Time) string {
	timestamp := header.Get(headerTimestamp)
	signedAt, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return RefusalInvalidSignature
	}
	window := int64(signatureWindow / time.Second)
	// Compare without subtracting, so a timestamp near the limits of int64 cannot wrap around.
	if signedAt > now.Unix()+window || signedAt < now.Unix()-window {
		return RefusalStaleSignature
	}
	runID := header.Get(headerRunID)
	if runID == "" || len(h.secrets) == 0 {
		return RefusalInvalidSignature
	}
	for _, name := range [...]string{headerSignature, headerSignaturePrevious} {
		signature := header.Get(name)
		if signature == "" {
			continue
		}
		for _, secret := range h.secrets {
			// VerifyRequestSignature compares in constant time (crypto.ConstantTimeEqual).
			if crypto.VerifyRequestSignature(crypto.SigningSecrets{Current: secret}, timestamp, runID, body, signature, now) == nil {
				return ""
			}
		}
	}
	return RefusalInvalidSignature
}

// parse reads the body and checks it against the signed headers, step 4, then the protocol version
// and the body, step 5.
func (h *Handler) parse(header http.Header, body []byte) (Call, *Refusal) {
	if err := checkJSON(body); err != nil {
		return Call{}, &Refusal{Refusal: RefusalInvalidCall, Message: "the body is not valid JSON"}
	}
	var call Call
	if err := decode(body, &call); err != nil {
		return Call{}, &Refusal{Refusal: RefusalInvalidCall, Message: "the body is not a call"}
	}
	if header.Get(headerRunID) != call.RunID {
		return Call{}, &Refusal{Refusal: RefusalInvalidSignature}
	}
	if deadline := header.Get(headerDeadline); deadline != "" && deadline != call.Deadline {
		return Call{}, &Refusal{Refusal: RefusalInvalidSignature}
	}
	if key := header.Get(headerIdempotencyKey); key != "" && key != call.IdempotencyKey {
		return Call{}, &Refusal{Refusal: RefusalInvalidSignature}
	}
	if call.Protocol != Version {
		return Call{}, &Refusal{
			Refusal: RefusalProtocolUnsupported, Message: "this client speaks protocol " + Version,
			MinimumVersion: Version, MaximumVersion: Version,
		}
	}
	if err := validateCall(&call); err != nil {
		return Call{}, &Refusal{Refusal: RefusalInvalidCall, Message: err.Error()}
	}
	return call, nil
}

// admit applies the duplicate rule, then finds the workflow and checks the code version. Only a
// call that passes every check is remembered.
func (h *Handler) admit(call *Call, now time.Time) (Workflow, *Refusal) {
	if h.claims.seen(call.RunID, call.Claim, now) {
		return nil, &Refusal{Refusal: RefusalDuplicateCall, Message: "this claim of the run was called before"}
	}
	workflow, ok := h.workflows[call.Workflow]
	if !ok {
		return nil, &Refusal{Refusal: RefusalUnknownWorkflow, Message: "this handler does not serve the workflow"}
	}
	if call.CodeVersion != h.codeVersion {
		return nil, &Refusal{Refusal: RefusalVersionGone, CodeVersion: h.codeVersion, Message: "this handler runs another code version"}
	}
	if !h.claims.remember(call.RunID, call.Claim, now) {
		// Another request with the same claim got in between the check and here.
		return nil, &Refusal{Refusal: RefusalDuplicateCall, Message: "this claim of the run was called before"}
	}
	return workflow, nil
}

// validateCall checks what the schema of a call says and the decoder cannot.
func validateCall(call *Call) error {
	if err := validateFields(call); err != nil {
		return err
	}
	if call.Deadline != "" {
		if _, err := parseTime(call.Deadline); err != nil {
			return errors.New("deadline is not a time of the protocol")
		}
	}
	if err := validateJournal("journal", call.Journal); err != nil {
		return err
	}
	if call.Cleanup != nil {
		if call.Cleanup.RunID == "" || call.Cleanup.Journal == nil {
			return errors.New("cleanup needs run_id and journal")
		}
		return validateJournal("cleanup journal", call.Cleanup.Journal)
	}
	return nil
}

// validateFields checks the fields of a call that stand alone.
func validateFields(call *Call) error {
	switch {
	case !strings.HasPrefix(call.RunID, "run_") || len(call.RunID) > maxIDBytes:
		return errors.New("run_id is not the id of a run")
	case !validName(call.Workflow):
		return errors.New("workflow is not a valid name")
	case !validCodeVersion(call.CodeVersion):
		return errors.New("code_version is not valid")
	case call.Claim < 1 || call.Claim > maxInteger, call.Attempt < 1:
		return errors.New("claim and attempt start at 1")
	case !between(len(call.IdempotencyKey), 1, maxIDBytes):
		return errors.New("idempotency_key must have 1 to 128 characters")
	}
	return validateBounds(call)
}

// validateBounds checks the sizes and times of a call.
func validateBounds(call *Call) error {
	most := maxCallTime.Milliseconds()
	switch {
	case !between(call.BudgetMS, 1, most) || !between(call.TimeoutMS, 1, most):
		return errors.New("budget_ms and timeout_ms must be between 1 ms and 24 h")
	case call.Journal == nil, call.Steps < 0:
		return errors.New("journal and steps are required")
	case call.Input != nil && call.InputRef != nil:
		return errors.New("input and input_ref are both set")
	case !between(call.Limits.InlineBytes, 1024, maxInlineBytes), call.Limits.Steps < 1, call.Limits.Branches < 1:
		return errors.New("limits are out of range")
	}
	return nil
}

func between[T cmp.Ordered](v, low, high T) bool { return v >= low && v <= high }

func validateJournal(what string, rows []Row) error {
	for i := range rows {
		if err := validateRow(&rows[i]); err != nil {
			return fmt.Errorf("%s row %d: %w", what, i, err)
		}
	}
	return nil
}

func validateRow(row *Row) error {
	switch {
	case !validName(row.Name):
		return errors.New("name is not valid")
	case len(row.Branch) > maxBranchBytes:
		return errors.New("branch is too long")
	case row.Counter < 0, row.Attempt < 0:
		return errors.New("counter and attempt are not negative")
	case row.Result != nil && row.ResultRef != nil:
		return errors.New("result and result_ref are both set")
	}
	switch row.State {
	case stateRunning, stateWaiting, stateCompleted, stateFailed:
		return nil
	default:
		return errors.New("state is not known")
	}
}

func validCodeVersion(version string) bool {
	if version == "" || len(version) > maxCodeVersionBytes {
		return false
	}
	for i := range len(version) {
		c := version[i]
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !alnum && (i == 0 || !strings.ContainsRune("._:+/@-", rune(c))) {
			return false
		}
	}
	return true
}

func writeRefusal(w http.ResponseWriter, refusal *Refusal) {
	refusal.Protocol = Version
	body, err := encode(refusal)
	if err != nil {
		body = []byte(`{"protocol":"` + Version + `","refusal":"` + refusal.Refusal + `"}`)
	}
	w.Header().Set("Content-Type", contentTypeJSON)
	w.Header().Set(headerRefusal, refusal.Refusal)
	w.WriteHeader(refusalStatus[refusal.Refusal])
	_, _ = w.Write(body)
}

func writeOutcome(w http.ResponseWriter, outcome *Outcome) {
	outcome.Protocol = Version
	outcome.Message = cutText(outcome.Message, maxMessageRunes)
	body, err := encode(outcome)
	if err != nil {
		body = []byte(`{"protocol":"` + Version + `","outcome":"stopped","message":"the outcome could not be written"}`)
	}
	w.Header().Set("Content-Type", contentTypeOutcome)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// claimSet remembers the (run, claim) pairs that serve() accepted, so that a call captured inside
// the time window is refused when it comes again. It holds at most size pairs, each for ttl.
type claimSet struct {
	mu    sync.Mutex
	size  int
	ttl   time.Duration
	at    map[claimKey]time.Time
	order []claimKey // the pairs in the order they came, oldest first
}

type claimKey struct {
	runID string
	claim int64
}

func newClaimSet(size int, ttl time.Duration) *claimSet {
	return &claimSet{size: size, ttl: ttl, at: make(map[claimKey]time.Time)}
}

func (m *claimSet) seen(runID string, claim int64, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forget(now)
	_, ok := m.at[claimKey{runID: runID, claim: claim}]
	return ok
}

// remember adds a pair, and reports false if it was there already.
func (m *claimSet) remember(runID string, claim int64, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forget(now)
	key := claimKey{runID: runID, claim: claim}
	if _, ok := m.at[key]; ok {
		return false
	}
	if len(m.order) >= m.size {
		delete(m.at, m.order[0])
		m.order = m.order[1:]
	}
	m.at[key] = now
	m.order = append(m.order, key)
	return true
}

// forget drops the pairs older than ttl. A clock that goes back keeps them longer, never shorter.
func (m *claimSet) forget(now time.Time) {
	drop := 0
	for _, key := range m.order {
		if now.Sub(m.at[key]) < m.ttl {
			break
		}
		delete(m.at, key)
		drop++
	}
	if drop > 0 {
		m.order = append(m.order[:0:0], m.order[drop:]...)
	}
}

// cutText keeps at most the given number of characters of text.
func cutText(text string, most int) string {
	for i := range text {
		if most == 0 {
			return text[:i]
		}
		most--
	}
	return text
}
