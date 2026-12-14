package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"time"
)

const (
	requestTimeout   = 10 * time.Second
	maxResponseBytes = 1 << 20
	apiRetryPause    = 200 * time.Millisecond
)

// restAPI is the few REST calls a session needs.
type restAPI struct {
	server Server
	client *http.Client
	// patience is how long a call is tried again while the server is busy, as one that has
	// just started is.
	patience time.Duration
}

func (a restAPI) createJob(ctx context.Context, name string, fields map[string]any) (string, error) {
	body := map[string]any{
		"project_id": a.server.ProjectID, "name": name, "slug": name,
		"execution_mode": "worker", "queue_name": name,
	}
	maps.Copy(body, fields)
	var job struct {
		ID string `json:"id"`
	}
	if err := a.do(ctx, http.MethodPost, "/v1/jobs/", body, &job); err != nil {
		return "", fmt.Errorf("create the job: %w", err)
	}
	return job.ID, nil
}

func (a restAPI) trigger(ctx context.Context, jobID string, answers []Answer) (string, error) {
	var run struct {
		ID string `json:"id"`
	}
	body := map[string]any{"payload": map[string]any{"answers": answers}}
	if err := a.do(ctx, http.MethodPost, "/v1/jobs/"+jobID+"/trigger", body, &run); err != nil {
		return "", fmt.Errorf("trigger the job: %w", err)
	}
	return run.ID, nil
}

func (a restAPI) get(ctx context.Context, path string, out any) error {
	return a.do(ctx, http.MethodGet, path, nil, out)
}

// do sends one request, again for as long as the server says it is busy. Only an answer
// that did nothing is tried again.
func (a restAPI) do(ctx context.Context, method, path string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, a.patience)
	defer cancel()
	for {
		code, answer, err := a.once(ctx, method, path, data)
		switch {
		case err != nil:
			return fmt.Errorf("%s %s: %w", method, path, err)
		case code < http.StatusMultipleChoices:
			if err := json.Unmarshal(answer, out); err != nil {
				return fmt.Errorf("%s %s: decode answer: %w", method, path, err)
			}
			return nil
		case code != http.StatusTooManyRequests && code != http.StatusServiceUnavailable || pause(ctx, apiRetryPause) != nil:
			return fmt.Errorf("%s %s: status %d: %s", method, path, code, bytes.TrimSpace(answer))
		}
	}
}

func (a restAPI) once(ctx context.Context, method, path string, data []byte) (code int, answer []byte, err error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, a.server.BaseURL+path, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.server.APIKey)
	resp, err := a.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err = io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	return resp.StatusCode, answer, err
}
