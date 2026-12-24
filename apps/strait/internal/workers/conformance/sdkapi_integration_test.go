//go:build integration

package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
)

const (
	sdkPatience  = 30 * time.Second
	runPollEvery = 100 * time.Millisecond
)

// sdkScopes are what the key of the app holds: register its jobs and workflows, connect a worker, trigger,
// send events and read what they did. Registering the workflows at another address, as a second code version
// does, also needs secrets:write. Registering jobs that exist needs schedules:read, as register keeps the schedules
// of the code in step.
var sdkScopes = []string{
	domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionJobsTrigger,
	domain.PermissionWorkflowsRead, domain.PermissionWorkflowsWrite, domain.PermissionWorkflowsTrigger,
	domain.PermissionRunsRead, domain.PermissionRunsWrite,
	domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionEventsSend,
	domain.PermissionWorkersConnect, domain.PermissionWorkersRead, domain.PermissionSecretsWrite,
	domain.PermissionSchedulesRead,
}

// sdkProject is one project of the server for the app, and a project-wide API key of it. The key is not bound
// to an environment: such a key may create a job only with its environment_id, which the app's register does
// not send.
type sdkProject struct {
	Server

	api restAPI
}

// newSDKProject makes a project and a key of it, so that every case of one mode sees only its own jobs,
// workflows and runs.
func newSDKProject(t *testing.T, base Server) *sdkProject {
	t.Helper()
	server := base
	server.ProjectID = publicid.Encode(domain.IDPrefixProject, domain.NewIDString())
	var key struct {
		Key    string `json:"key"`
		Detail string `json:"detail"`
	}
	status := internalPost(t, server, "/v2/api-keys", map[string]any{
		"project_id": server.ProjectID, "name": "conformance-sdk", "expires_in_days": 1, "scopes": sdkScopes,
	}, &key)
	require.Equal(t, http.StatusCreated, status, key.Detail)
	server.APIKey = key.Key
	return &sdkProject{Server: server, api: restAPI{server: server, client: http.DefaultClient, patience: sdkPatience}}
}

// internalPost sends a request with the internal management secret, as the operator of the instance.
func internalPost(t *testing.T, server Server, path string, body, out any) int {
	t.Helper()
	data, err := json.Marshal(body)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.BaseURL+path, bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", internalSecret)
	req.Header.Set("X-Project-Id", server.ProjectID)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.NoError(t, json.NewDecoder(resp.Body).Decode(out))
	return resp.StatusCode
}

// page is a list answer of the REST API.
type page[T any] struct {
	Data []T `json:"data"`
}

// workflowID returns the id of the workflow with slug, once the app registered it.
func (p *sdkProject) workflowID(ctx context.Context, slug string) (string, error) {
	var found string
	err := p.until(ctx, "the workflow "+slug+" is registered", func() (bool, error) {
		var list page[struct {
			ID   string `json:"id"`
			Slug string `json:"slug"`
		}]
		if err := p.api.get(ctx, "/v2/workflows?limit=100", &list); err != nil {
			return false, err
		}
		for _, w := range list.Data {
			if w.Slug == slug {
				found = w.ID
				return true, nil
			}
		}
		return false, nil
	})
	return found, err
}

// jobID returns the id of the job with slug.
func (p *sdkProject) jobID(ctx context.Context, slug string) (string, error) {
	var found string
	err := p.until(ctx, "the job "+slug+" exists", func() (bool, error) {
		var list page[struct {
			ID   string `json:"id"`
			Slug string `json:"slug"`
		}]
		if err := p.api.get(ctx, "/v2/jobs?limit=100", &list); err != nil {
			return false, err
		}
		for _, j := range list.Data {
			if j.Slug == slug {
				found = j.ID
				return true, nil
			}
		}
		return false, nil
	})
	return found, err
}

func (p *sdkProject) triggerWorkflow(ctx context.Context, workflowID string, payload any) (string, error) {
	var run struct {
		ID string `json:"id"`
	}
	if err := p.api.do(ctx, http.MethodPost, "/v2/workflows/"+workflowID+"/trigger", map[string]any{"payload": payload}, &run); err != nil {
		return "", fmt.Errorf("trigger the workflow: %w", err)
	}
	return run.ID, nil
}

func (p *sdkProject) triggerJob(ctx context.Context, jobID string, payload any) (string, error) {
	var run struct {
		ID string `json:"id"`
	}
	if err := p.api.do(ctx, http.MethodPost, "/v2/jobs/"+jobID+"/trigger", map[string]any{"payload": payload}, &run); err != nil {
		return "", fmt.Errorf("trigger the job: %w", err)
	}
	return run.ID, nil
}

// sendEvent sends an event to the waits on key.
func (p *sdkProject) sendEvent(ctx context.Context, key string, payload any) error {
	var out map[string]any
	if err := p.api.do(ctx, http.MethodPost, "/v2/events", map[string]any{"key": key, "payload": payload}, &out); err != nil {
		return fmt.Errorf("send the event %s: %w", key, err)
	}
	return nil
}

// run reads a run.
func (p *sdkProject) run(ctx context.Context, runID string) (map[string]any, error) {
	var run map[string]any
	if err := p.api.get(ctx, "/v2/runs/"+runID, &run); err != nil {
		return nil, err
	}
	return run, nil
}

// terminal are the states a run ends in.
var terminal = map[string]bool{
	"completed": true, "failed": true, "dead_letter": true, "canceled": true, "timed_out": true, "expired": true,
	"crashed": true, "system_failed": true,
}

// awaitRun reads the run until its status is one of want, or it ends in another.
func (p *sdkProject) awaitRun(ctx context.Context, runID string, patience time.Duration, want ...string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	var last map[string]any
	for {
		run, err := p.run(ctx, runID)
		if err != nil {
			return last, fmt.Errorf("the run %s did not reach %v: %w (last: %v)", runID, want, err, last)
		}
		last = run
		status, _ := run["status"].(string)
		if slices.Contains(want, status) {
			return run, nil
		}
		if terminal[status] {
			return run, fmt.Errorf("the run %s ended %s, want %v: %v", runID, status, want, run)
		}
		if err := pause(ctx, runPollEvery); err != nil {
			return last, fmt.Errorf("the run %s did not reach %v: %w (last: %v)", runID, want, err, last)
		}
	}
}

// journalRow is one saved step of a workflow run, as the REST API lists it.
type journalRow struct {
	StepRef  string          `json:"step_ref"`
	Status   string          `json:"status"`
	Attempt  int             `json:"attempt"`
	Output   json.RawMessage `json:"output"`
	Error    string          `json:"error"`
	Workflow *struct {
		Kind       string          `json:"kind"`
		Branch     string          `json:"branch"`
		Counter    int             `json:"counter"`
		TimedOut   bool            `json:"timed_out"`
		ChildRunID *string         `json:"child_run_id"`
		Error      json.RawMessage `json:"error"`
	} `json:"workflow"`
}

// journal lists the saved steps of a workflow run.
func (p *sdkProject) journal(ctx context.Context, runID string) ([]journalRow, error) {
	var rows page[journalRow]
	if err := p.api.get(ctx, "/v2/runs/"+runID+"/steps?limit=100", &rows); err != nil {
		return nil, err
	}
	return rows.Data, nil
}

// awaitWait returns once the run waits on the event key. Its error describes the run.
func (p *sdkProject) awaitWait(ctx context.Context, runID, key string) error {
	err := p.until(ctx, "a wait on "+key, func() (bool, error) {
		var list page[map[string]any]
		if err := p.api.get(ctx, "/v2/waits?key="+url.QueryEscape(key), &list); err != nil {
			return false, err
		}
		for _, w := range list.Data {
			if s, _ := w["status"].(string); s == "" || strings.EqualFold(s, "waiting") || strings.EqualFold(s, "open") {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("%w; %s", err, p.describe(ctx, runID))
	}
	return nil
}

// describe is the state of a run and its journal, for a failure.
func (p *sdkProject) describe(ctx context.Context, runID string) string {
	ctx = context.WithoutCancel(ctx)
	run, err := p.run(ctx, runID)
	if err != nil {
		return fmt.Sprintf("run %s: %v", runID, err)
	}
	rows, err := p.journal(ctx, runID)
	return fmt.Sprintf("run %s: status %v attempt %v error %v; journal %v (%v)", runID, run["status"], run["attempt"], run["error"], rowLines(rows), err)
}

// until calls done until it reports true, for at most sdkPatience.
func (p *sdkProject) until(ctx context.Context, what string, done func() (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, sdkPatience)
	defer cancel()
	var last error
	for {
		ok, err := done()
		if ok {
			return nil
		}
		if err != nil {
			last = err
		}
		if err := pause(ctx, runPollEvery); err != nil {
			if last == nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			return fmt.Errorf("%s: %w (last error: %w)", what, err, last)
		}
	}
}
