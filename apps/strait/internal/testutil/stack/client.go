//go:build integration || crash

package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
)

// ErrNoAPI means no process that serves the API is running.
var ErrNoAPI = errors.New("no running api process")

// Response is one answer of the API.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Decode reads the body as JSON into out.
func (r Response) Decode(out any) error {
	if err := json.Unmarshal(r.Body, out); err != nil {
		return fmt.Errorf("decode response (status %d): %w: %s", r.Status, err, r.Body)
	}
	return nil
}

// APIProcess returns a running process that serves the API, or nil.
func (s *Stack) APIProcess() *Process {
	for _, p := range s.procs {
		if p.ServesAPI() && p.Running() {
			return p
		}
	}
	return nil
}

// Request sends one request to a running API process and returns its answer,
// whatever its status. body is sent as JSON unless it is nil. A request whose
// header names no Authorization goes as the harness's internal client of the
// stack's project: the internal management secret and X-Project-Id. The error
// is for a request that got no answer.
func (s *Stack) Request(ctx context.Context, method, path string, header http.Header, body any) (Response, error) {
	p := s.APIProcess()
	if p == nil {
		return Response{}, ErrNoAPI
	}
	var reader io.Reader = http.NoBody
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return Response{}, fmt.Errorf("encode request: %w", err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.BaseURL()+path, reader)
	if err != nil {
		return Response{}, fmt.Errorf("build request: %w", err)
	}
	maps.Copy(req.Header, header)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if req.Header.Get("Authorization") == "" {
		req.Header.Set("X-Internal-Secret", s.internalSecret)
		if req.Header.Get("X-Project-Id") == "" {
			req.Header.Set("X-Project-Id", s.projectID)
		}
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return Response{}, fmt.Errorf("%s %s: %w", strings.ToLower(method), path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return Response{Status: resp.StatusCode, Header: resp.Header}, fmt.Errorf("read response: %w", err)
	}
	return Response{Status: resp.StatusCode, Header: resp.Header, Body: raw}, nil
}

// Post sends a JSON POST as the harness's internal client.
func (s *Stack) Post(ctx context.Context, path, idempotencyKey string, body, out any) (int, error) {
	return s.PostAs(ctx, path, idempotencyKey, "", body, out)
}

// PostAs is Post with an optional actor. The internal management secret
// trusts X-Actor-Id, which the approve route needs as the approver.
func (s *Stack) PostAs(ctx context.Context, path, idempotencyKey, actor string, body, out any) (int, error) {
	header := http.Header{}
	if idempotencyKey != "" {
		header.Set("Idempotency-Key", idempotencyKey)
	}
	if actor != "" {
		header.Set("X-Actor-Id", actor)
	}
	return s.PostWithHeader(ctx, path, header, body, out)
}

// PostWithHeader is Post with headers of the caller's own. An answer with an
// error status is an error that holds its body; a 2xx answer is decoded into out.
func (s *Stack) PostWithHeader(ctx context.Context, path string, header http.Header, body, out any) (int, error) {
	resp, err := s.Request(ctx, http.MethodPost, path, header, body)
	if err != nil {
		return resp.Status, err
	}
	if resp.Status >= http.StatusMultipleChoices {
		return resp.Status, fmt.Errorf("post %s: status %d: %s", path, resp.Status, bytes.TrimSpace(resp.Body))
	}
	if out != nil {
		if err := json.Unmarshal(resp.Body, out); err != nil {
			return resp.Status, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.Status, nil
}
