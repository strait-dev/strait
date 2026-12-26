package workflows

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
)

// The describe call of an endpoint sync: Strait asks serve() what it runs, then registers the answer. The call is a
// signed call of the protocol with no run behind it (protocol/workflow/v1/README.md, The describe call).
const (
	// HeaderCall marks the kind of a call that has no run. It is not signed: the dsc_ run id is.
	HeaderCall = "X-Strait-Call"
	// CallDescribe is the value of HeaderCall on a describe call.
	CallDescribe = "describe"
	// DescribeRunPrefix starts the run id of a describe call, and only of one.
	DescribeRunPrefix = "dsc_"
	// MaxDescribeAnswerBytes is the longest answer Strait reads: a registration of 100 workflows with their schemas
	// fits well under it.
	MaxDescribeAnswerBytes = 8 << 20
	// DescribeTimeout bounds the whole describe call, the answer included.
	DescribeTimeout = 15 * time.Second
	// MaxDescribedJobs is the most jobs one answer may describe, the limit of the workflows of a registration.
	MaxDescribedJobs = domain.MaxWorkflowsPerRegistration
)

// The codes only a sync answers.
const (
	CodeEnvironmentNotFound      = "environment_not_found"
	CodeSSRFBlocked              = "ssrf_blocked"
	CodeEndpointUnreachable      = "endpoint_unreachable"
	CodeDescribeSignatureInvalid = "describe_signature_invalid"
	CodeDescribeInvalid          = "describe_invalid"
	CodeSigningSecretRequired    = "signing_secret_required"
)

// fieldURL is the field of a request or an answer that names an address.
const fieldURL = "url"

// describeBody is the body of every describe call.
var describeBody = []byte(`{"type":"describe"}`)

// Description is the answer of a describe call, checked.
type Description struct {
	Protocol, SDKName, SDKVersion, CodeVersion string
	// PerBuildURL is the address of this one build, or empty when its host gives none.
	PerBuildURL string
	Workflows   []domain.WorkflowDefinitionInput
	Jobs        []DescribedJob
	// Schedules are those the code declares for its jobs and then its workflows.
	Schedules []DescribedSchedule
}

// DescribedJob is a job of a description. A schema it does not have is nil.
type DescribedJob struct {
	Slug                      string
	InputSchema, ResultSchema json.RawMessage
	Settings                  JobSettings
}

// JobSettings are the settings of a job that its code sets, by the names of the job routes. A nil one is not in the
// code. Their values are not checked here: the job routes know the rules.
type JobSettings struct {
	MaxAttempts          *int            `json:"max_attempts"`
	RetryPolicy          json.RawMessage `json:"retry_policy"`
	TimeoutSecs          *int            `json:"timeout_secs"`
	RunTimeoutSecs       *int            `json:"run_timeout_secs"`
	RunTTLSecs           *int            `json:"run_ttl_secs"`
	QueueName            *string         `json:"queue_name"`
	MaxConcurrency       *int            `json:"max_concurrency"`
	MaxConcurrencyPerKey *int            `json:"max_concurrency_per_key"`
	RateLimitMax         *int            `json:"rate_limit_max"`
	RateLimitWindowSecs  *int            `json:"rate_limit_window_secs"`
	DebounceWindowSecs   *int            `json:"debounce_window_secs"`
	BatchWindowSecs      *int            `json:"batch_window_secs"`
	BatchMaxSize         *int            `json:"batch_max_size"`
}

// DescribedSchedule is a schedule that the code declares, with the defaults of what it leaves out. Its target has no
// id yet, only a slug.
type DescribedSchedule struct {
	// Field is where the answer has it, such as jobs[0].schedules[1].
	Field      string
	TargetSlug string
	Schedule   domain.Schedule
}

// describeAnswer is the answer of a describe call as serve() sends it.
type describeAnswer struct {
	Protocol    string               `json:"protocol"`
	SDK         string               `json:"sdk"`
	CodeVersion string               `json:"code_version"`
	URL         *string              `json:"url"`
	Workflows   []describedWorkflow  `json:"workflows"`
	Jobs        []describedJobAnswer `json:"jobs"`
}

// describedWorkflow is one workflow in the shape of register-request.json.
type describedWorkflow struct {
	Slug              string          `json:"slug"`
	Name              string          `json:"name"`
	Description       string          `json:"description"`
	InputSchema       json.RawMessage `json:"input_schema"`
	Retry             json.RawMessage `json:"retry"`
	BudgetMS          int64           `json:"budget_ms"`
	TimeoutMS         int64           `json:"timeout_ms"`
	RunTimeoutMS      int64           `json:"run_timeout_ms"`
	VersionGonePolicy string          `json:"version_gone_policy"`

	Schedules []describedScheduleAnswer `json:"schedules"`
}

type describedJobAnswer struct {
	JobSettings

	Slug         string          `json:"slug"`
	InputSchema  json.RawMessage `json:"input_schema"`
	ResultSchema json.RawMessage `json:"result_schema"`

	Schedules []describedScheduleAnswer `json:"schedules"`
}

type describedScheduleAnswer struct {
	Name          string          `json:"name"`
	Cron          string          `json:"cron"`
	Timezone      string          `json:"timezone"`
	OverlapPolicy string          `json:"overlap_policy"`
	Payload       json.RawMessage `json:"payload"`
}

func describeInvalid(field, message string) *Error {
	return &Error{Code: CodeDescribeInvalid, Status: http.StatusUnprocessableEntity, Field: field, Message: message}
}

// CheckSyncURL checks an address a sync names or an endpoint answers with: an http or https address of at most 2048
// bytes with no credentials, which passes the SSRF guard. field names it in the refusal.
func (s *Service) CheckSyncURL(ctx context.Context, field, rawURL string) error {
	u, err := url.Parse(rawURL)
	lower := strings.ToLower(rawURL)
	if err != nil || len(rawURL) > domain.MaxWorkflowURLSize || u.Host == "" || u.User != nil ||
		(!strings.HasPrefix(lower, "https://") && !strings.HasPrefix(lower, "http://")) {
		return badRequest(field, "must be an http or https address of at most 2048 bytes with no credentials")
	}
	if err := s.checkURL(ctx, rawURL); err != nil {
		return &Error{
			Code: CodeSSRFBlocked, Status: http.StatusUnprocessableEntity, Field: field,
			Message: "the address is not one Strait may call",
		}
	}
	return nil
}

// Describe makes the signed describe call to the endpoint at rawURL and returns its checked answer. The caller has
// checked rawURL with CheckSyncURL; every dial of the call passes the SSRF guard again. A refusal is an *Error:
// endpoint_unreachable and describe_signature_invalid (502) for the call, describe_invalid (422) for the answer.
func (s *Service) Describe(ctx context.Context, rawURL string, secret crypto.Secret) (*Description, error) {
	ctx, cancel := context.WithTimeout(ctx, DescribeTimeout)
	defer cancel()
	req, err := newDescribeRequest(ctx, rawURL, secret, s.now())
	if err != nil {
		return nil, err
	}
	resp, err := s.describeClient.Do(req)
	if err != nil {
		// The error of a dial quotes the address, which the caller named: say nothing more.
		return nil, &Error{
			Code: CodeEndpointUnreachable, Status: http.StatusBadGateway, Field: fieldURL,
			Message: "the describe call did not reach the endpoint, or it did not answer in time",
		}
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return nil, &Error{
			Code: CodeDescribeSignatureInvalid, Status: http.StatusBadGateway, Field: "signing_secret",
			Message: "the endpoint refused the signature of the describe call (" + strconv.Itoa(resp.StatusCode) + "): it holds another signing secret than Strait",
		}
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return nil, &Error{
			Code: CodeEndpointUnreachable, Status: http.StatusBadGateway, Field: fieldURL,
			Message: "the endpoint answered the describe call with status " + strconv.Itoa(resp.StatusCode),
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxDescribeAnswerBytes+1))
	if err != nil {
		return nil, &Error{
			Code: CodeEndpointUnreachable, Status: http.StatusBadGateway, Field: fieldURL,
			Message: "the answer of the describe call could not be read in time",
		}
	}
	if len(body) > MaxDescribeAnswerBytes {
		return nil, describeInvalid("", "the answer of the describe call is over "+strconv.Itoa(MaxDescribeAnswerBytes)+" bytes")
	}
	return s.parseDescription(ctx, body)
}

// newDescribeRequest builds the signed POST of a describe call, with a fresh dsc_ run id.
func newDescribeRequest(ctx context.Context, rawURL string, secret crypto.Secret, now time.Time) (*http.Request, error) {
	key := secret.Reveal()
	defer clear(key)
	if len(key) == 0 {
		return nil, errors.New("describe call: no signing secret")
	}
	runID, err := newDescribeRunID()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(describeBody))
	if err != nil {
		return nil, badRequest("url", "is not an address")
	}
	timestamp := strconv.FormatInt(now.Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderCall, CallDescribe)
	req.Header.Set(HeaderRunID, runID)
	req.Header.Set(HeaderTimestamp, timestamp)
	req.Header.Set(HeaderSignature, crypto.SignRequest(key, timestamp, runID, describeBody))
	return req, nil
}

// newDescribeRunID is dsc_ and the 26 characters of a new id, in the alphabet of every public id.
func newDescribeRunID() (string, error) {
	runID, err := domain.EncodeID(domain.IDPrefixRun, domain.NewID())
	if err != nil {
		return "", err
	}
	return DescribeRunPrefix + strings.TrimPrefix(runID, string(domain.IDPrefixRun)+"_"), nil
}

// parseDescription reads and checks an answer: its protocol, code version, SDK and per-build URL, and its
// workflows and jobs within the limits of a registration.
func (s *Service) parseDescription(ctx context.Context, body []byte) (*Description, error) {
	var answer describeAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, describeInvalid("", "the answer of the describe call is not a description in JSON")
	}
	if _, err := s.checkProtocol(answer.Protocol); err != nil {
		return nil, describeInvalid("protocol", "the endpoint speaks workflow protocol "+strconv.Quote(answer.Protocol)+"; this server speaks "+domain.WorkflowProtocolVersion)
	}
	desc := &Description{Protocol: answer.Protocol, CodeVersion: answer.CodeVersion}
	desc.SDKName, desc.SDKVersion = splitSDK(answer.SDK)
	if answer.URL != nil {
		desc.PerBuildURL = *answer.URL
	}
	reg := &RegisterRequest{CodeVersion: desc.CodeVersion, SDKName: desc.SDKName, SDKVersion: desc.SDKVersion, URL: "https://x"}
	if err := checkRegistrationFields(reg); err != nil {
		return nil, asDescribeInvalid(err)
	}
	if err := s.checkPerBuildURL(ctx, desc.PerBuildURL); err != nil {
		return nil, err
	}
	if len(answer.Workflows) == 0 && len(answer.Jobs) == 0 {
		return nil, describeInvalid("", "the endpoint describes no workflow and no job")
	}
	desc.Workflows = describedDefinitions(answer.Workflows)
	if len(desc.Workflows) > 0 {
		if _, err := checkDefinitions(desc.Workflows); err != nil {
			return nil, asDescribeInvalid(err)
		}
	}
	jobs, err := checkDescribedJobs(answer.Jobs)
	if err != nil {
		return nil, err
	}
	desc.Jobs = jobs
	if desc.Schedules, err = checkDescribedSchedules(&answer); err != nil {
		return nil, err
	}
	return desc, nil
}

// checkPerBuildURL checks the per-build URL of an answer, if it has one. A malformed address is a fault of the answer;
// one the guard refuses is ssrf_blocked.
func (s *Service) checkPerBuildURL(ctx context.Context, perBuildURL string) error {
	if perBuildURL == "" {
		return nil
	}
	err := s.CheckSyncURL(ctx, "per_build_url", perBuildURL)
	if refusal, ok := errors.AsType[*Error](err); ok && refusal.Code == CodeBadRequest {
		return asDescribeInvalid(err)
	}
	return err
}

// describedDefinitions are the workflows of an answer as a registration takes them. A null value is no value.
func describedDefinitions(answer []describedWorkflow) []domain.WorkflowDefinitionInput {
	definitions := make([]domain.WorkflowDefinitionInput, len(answer))
	for i := range answer {
		w := &answer[i]
		definitions[i] = domain.WorkflowDefinitionInput{
			Slug: w.Slug, Name: w.Name, Description: w.Description, InputSchema: nullIsAbsent(w.InputSchema),
			Retry: nullIsAbsent(w.Retry), BudgetMS: w.BudgetMS, TimeoutMS: w.TimeoutMS, RunTimeoutMS: w.RunTimeoutMS,
			VersionGone: domain.VersionGonePolicy(w.VersionGonePolicy),
		}
	}
	return definitions
}

func checkDescribedJobs(answer []describedJobAnswer) ([]DescribedJob, error) {
	if len(answer) > MaxDescribedJobs {
		return nil, describeInvalid("jobs", "the endpoint describes more than "+strconv.Itoa(MaxDescribedJobs)+" jobs")
	}
	seen := make(map[string]struct{}, len(answer))
	jobs := make([]DescribedJob, len(answer))
	for i := range answer {
		j := &answer[i]
		field := "jobs[" + strconv.Itoa(i) + "].slug"
		if err := domain.CheckSlug(j.Slug, domain.MaxJobSlugLength); err != nil {
			return nil, describeInvalid(field, err.Error())
		}
		if _, ok := seen[j.Slug]; ok {
			return nil, describeInvalid(field, "is listed twice")
		}
		seen[j.Slug] = struct{}{}
		settings := j.JobSettings
		settings.RetryPolicy = nullIsAbsent(settings.RetryPolicy)
		jobs[i] = DescribedJob{
			Slug: j.Slug, InputSchema: nullIsAbsent(j.InputSchema), ResultSchema: nullIsAbsent(j.ResultSchema), Settings: settings,
		}
	}
	return jobs, nil
}

func checkDescribedSchedules(answer *describeAnswer) ([]DescribedSchedule, error) {
	var all []DescribedSchedule
	add := func(field string, kind domain.ScheduleTargetKind, slug string, answered []describedScheduleAnswer) error {
		schedules, err := schedulesOfTarget(field+".schedules", kind, slug, answered)
		all = append(all, schedules...)
		return err
	}
	for i := range answer.Jobs {
		job := &answer.Jobs[i]
		if err := add("jobs["+strconv.Itoa(i)+"]", domain.ScheduleTargetJob, job.Slug, job.Schedules); err != nil {
			return nil, err
		}
	}
	for i := range answer.Workflows {
		workflow := &answer.Workflows[i]
		if err := add("workflows["+strconv.Itoa(i)+"]", domain.ScheduleTargetWorkflow, workflow.Slug, workflow.Schedules); err != nil {
			return nil, err
		}
	}
	return all, nil
}

// schedulesOfTarget checks the schedules of one job or workflow for what they can be checked for without the project.
// Each name has the mark of a schedule made by code: without it a sync could take over one that a person made.
func schedulesOfTarget(field string, kind domain.ScheduleTargetKind, slug string, answered []describedScheduleAnswer) ([]DescribedSchedule, error) {
	if len(answered) > domain.MaxSchedulesPerTarget {
		return nil, describeInvalid(field, "there are more than "+strconv.Itoa(domain.MaxSchedulesPerTarget)+" schedules")
	}
	seen := make(map[string]struct{}, len(answered))
	schedules := make([]DescribedSchedule, len(answered))
	for i, s := range answered {
		at := field + "[" + strconv.Itoa(i) + "]"
		if name, marked := strings.CutPrefix(s.Name, domain.CodeSchedulePrefix); !marked || name == "" {
			return nil, describeInvalid(at+".name", "must be a name after "+strconv.Quote(domain.CodeSchedulePrefix))
		}
		if _, ok := seen[s.Name]; ok {
			return nil, describeInvalid(at+".name", "is listed twice")
		}
		seen[s.Name] = struct{}{}
		schedule := domain.Schedule{
			TargetKind: kind, Name: s.Name, Cron: s.Cron, Timezone: s.Timezone,
			OverlapPolicy: cmp.Or(domain.CronOverlapPolicy(s.OverlapPolicy), domain.OverlapPolicyAllow), Payload: nullIsAbsent(s.Payload),
		}
		if err := domain.CheckSchedule(&schedule); err != nil {
			return nil, describeInvalid(at, err.Error())
		}
		schedules[i] = DescribedSchedule{Field: at, TargetSlug: slug, Schedule: schedule}
	}
	return schedules, nil
}

// asDescribeInvalid makes a refusal of the fields of a registration a refusal of the answer that held them.
func asDescribeInvalid(err error) error {
	if refusal, ok := errors.AsType[*Error](err); ok {
		return describeInvalid(refusal.Field, refusal.Message)
	}
	return err
}

// splitSDK splits name@version at its last @, so a scoped package name such as @strait/ts keeps its own.
func splitSDK(sdk string) (name, version string) {
	at := strings.LastIndex(sdk, "@")
	if at <= 0 {
		return sdk, ""
	}
	return sdk[:at], sdk[at+1:]
}

// nullIsAbsent reads a JSON null as no value.
func nullIsAbsent(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	return raw
}

// newDescribeClient is the guarded client of describe calls: every dial passes the SSRF guard, no redirect is
// followed, and a call ends after DescribeTimeout.
func newDescribeClient(allowPrivate bool) *http.Client {
	return dispatch.NewHTTPClient(dispatch.HTTPClientConfig{Timeout: DescribeTimeout, AllowPrivateEndpoints: allowPrivate})
}
