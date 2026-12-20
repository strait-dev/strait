//go:build crash

package crash

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"strait/internal/domain"
)

// maxRetryDelaySecs caps the retry delay of every job the harness creates. The
// default policy doubles from 1 s up to an hour, so the ninth retry of an unlucky
// run would wait longer than recoveryBound and look like a lost run.
const maxRetryDelaySecs = 60

// JobSpec describes a job the harness creates. Failed attempts retry on the
// engine's default policy for job runs (1 s doubling with 20 % jitter), capped at
// maxRetryDelaySecs.
type JobSpec struct {
	Name string
	// MaxAttempts bounds attempts per run, including attempts lost to kills.
	// The default is 10.
	MaxAttempts int
	// TimeoutSecs bounds one call to the endpoint. The default is 30.
	TimeoutSecs int
}

// JobOptions changes what CreateJobWith sends beyond a JobSpec.
type JobOptions struct {
	// EndpointURL is where the job dispatches. The default is the stack's
	// endpoint; a Gate's, CallTap's, or other Endpoint's URL puts it in front.
	EndpointURL string
	// Fields are added to the create-job request over the defaults, for
	// settings CreateJob does not set, such as "max_concurrency".
	Fields map[string]any
}

// ErrNoAPI means no process that serves the API is running.
var ErrNoAPI = errors.New("no running api process")

// CreateJob creates an HTTP job on the stack's endpoint and returns its ID.
func (s *Stack) CreateJob(ctx context.Context, spec JobSpec) (string, error) {
	return s.CreateJobWith(ctx, spec, JobOptions{})
}

// CreateJobWith creates an HTTP job in the stack's project with the endpoint
// and extra fields from opts and returns its ID. Every job the harness creates,
// pipeline steps included, goes through here.
func (s *Stack) CreateJobWith(ctx context.Context, spec JobSpec, opts JobOptions) (string, error) {
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = 10
	}
	if spec.TimeoutSecs == 0 {
		spec.TimeoutSecs = 30
	}
	endpoint := opts.EndpointURL
	if endpoint == "" {
		endpoint = s.Endpoint.URL()
	}
	body := map[string]any{
		bodyProjectID:  s.projectID,
		bodyName:       spec.Name,
		bodySlug:       spec.Name,
		"endpoint_url": endpoint,
		"max_attempts": spec.MaxAttempts,
		"timeout_secs": spec.TimeoutSecs,
		"retry_policy": map[string]any{"max_delay_secs": maxRetryDelaySecs},
	}
	maps.Copy(body, opts.Fields)
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v2/jobs/", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create job %s: %w", spec.Name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create job %s: status %d", spec.Name, status)
	}
	return out.ID, nil
}

// CreateSchedule makes a schedule of a job and returns its ID. An empty policy is allow.
func (s *Stack) CreateSchedule(ctx context.Context, jobID, cron string, policy domain.CronOverlapPolicy) (string, error) {
	body := map[string]any{"target": map[string]any{"kind": "job", "id": jobID}, bodyName: "default", "cron": cron}
	if policy != "" {
		body["overlap_policy"] = policy
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v2/schedules", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create a schedule of job %s: %w", jobID, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create a schedule of job %s: status %d", jobID, status)
	}
	return out.ID, nil
}

// TriggerRun triggers one run of a job with an idempotency key and returns
// the run ID. It retries across API restarts with the same key until ctx
// ends, so a trigger whose response was lost to a kill does not create a
// second run.
func (s *Stack) TriggerRun(ctx context.Context, jobID, key string) (string, error) {
	return s.triggerJob(ctx, jobID, key, map[string]any{bodyPayload: map[string]any{bodyKey: key}})
}

// TriggerResult is the answer to one trigger request.
type TriggerResult struct {
	// Status is the HTTP status, or 0 when no answer arrived.
	Status int
	// RunID is the run the answer named, empty on an error status.
	RunID string
	// Refusal is the error of an answer with an error status, its body included: two
	// answers with one status can refuse for different reasons.
	Refusal string
}

// TriggerOnce sends one trigger request with an idempotency key and returns
// the answer without retrying, so a test can see each status the API gives
// for a key. An error status is a result, not an error; the error is for a
// request that got no answer.
func (s *Stack) TriggerOnce(ctx context.Context, jobID, key string) (TriggerResult, error) {
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v2/jobs/"+jobID+"/trigger", key, map[string]any{bodyPayload: map[string]any{bodyKey: key}}, &out)
	if status != 0 {
		result := TriggerResult{Status: status, RunID: out.ID}
		if err != nil {
			result.Refusal = err.Error()
		}
		return result, nil
	}
	return TriggerResult{}, err
}

// triggerJob is TriggerRun with the whole request body.
func (s *Stack) triggerJob(ctx context.Context, jobID, key string, body map[string]any) (string, error) {
	return retryTrigger(ctx, fmt.Sprintf("trigger job %s with key %s", jobID, key), func(ctx context.Context) (string, int, error) {
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v2/jobs/"+jobID+"/trigger", key, body, &out)
		return out.ID, status, err
	})
}

// retryTrigger calls send until it returns a run ID, with one retry policy for
// every trigger the harness makes: it gives up on a status that would answer
// the same way again (400, 422, and the other client errors) and retries a
// transport error or no API process (status 0), 409 (the first try with this
// key can still be in flight), 429, and 5xx, with the same key, until ctx ends.
func retryTrigger(ctx context.Context, what string, send func(context.Context) (id string, status int, err error)) (string, error) {
	backoff := firstTriggerBackoff
	var first error
	for {
		id, status, err := send(ctx)
		triggerAnswers.count(status)
		if err == nil && (status == http.StatusCreated || status == http.StatusOK) && id != "" {
			return id, nil
		}
		if err == nil {
			err = fmt.Errorf("status %d", status)
		}
		if first == nil {
			first = err
		}
		if !retryableTrigger(status) {
			return "", fmt.Errorf("%s: %w", what, err)
		}
		if serr := sleepCtx(ctx, backoff); serr != nil {
			return "", fmt.Errorf("%s: %w (first error: %w; last error: %w)", what, serr, first, err)
		}
		backoff = min(backoff*2, time.Second)
	}
}

// retryableTrigger reports whether a trigger that answered status may succeed
// when sent again with the same key.
func retryableTrigger(status int) bool {
	return status == 0 || status == http.StatusConflict || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func (s *Stack) apiProcess() *Process {
	for _, p := range s.procs {
		if p.ServesAPI() && p.Running() {
			return p
		}
	}
	return nil
}

// post sends a JSON POST as the harness's internal client.
func (s *Stack) post(ctx context.Context, path, idempotencyKey string, body, out any) (int, error) {
	return s.postAs(ctx, path, idempotencyKey, "", body, out)
}

// postAs is post with an optional actor. The internal management secret
// trusts X-Actor-Id, which the approve route needs as the approver.
func (s *Stack) postAs(ctx context.Context, path, idempotencyKey, actor string, body, out any) (int, error) {
	header := http.Header{}
	if idempotencyKey != "" {
		header.Set("Idempotency-Key", idempotencyKey)
	}
	if actor != "" {
		header.Set("X-Actor-Id", actor)
	}
	return s.postWithHeader(ctx, path, header, body, out)
}

// postWithHeader is post with headers of the caller's own.
func (s *Stack) postWithHeader(ctx context.Context, path string, header http.Header, body, out any) (int, error) {
	p := s.apiProcess()
	if p == nil {
		return 0, ErrNoAPI
	}
	data, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL()+path, bytes.NewReader(data))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	maps.Copy(req.Header, header)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", s.internalSecret)
	req.Header.Set("X-Project-Id", s.projectID)
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("post %s: %w", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode >= http.StatusMultipleChoices {
		return resp.StatusCode, fmt.Errorf("post %s: status %d: %s", path, resp.StatusCode, bytes.TrimSpace(raw))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

// triggerAnswers counts every answer retryTrigger saw, by HTTP status (0 for no
// answer), so a test can report how often the API pushed back.
var triggerAnswers statusCounts

type statusCounts struct {
	mu     sync.Mutex
	counts map[int]int
}

// String returns the counts so far, as "status=count" in status order.
func (c *statusCounts) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	statuses := slices.Sorted(maps.Keys(c.counts))
	parts := make([]string, 0, len(statuses))
	for _, status := range statuses {
		parts = append(parts, fmt.Sprintf("%d=%d", status, c.counts[status]))
	}
	return strings.Join(parts, " ")
}

func (c *statusCounts) count(status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = make(map[int]int)
	}
	c.counts[status]++
}

// TriggerAnswers reports the statuses every trigger of this test binary has
// been answered with, as "status=count" in status order.
func TriggerAnswers() string { return triggerAnswers.String() }
