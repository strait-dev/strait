package workflowclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"strconv"
)

// Transport is how a call talks to Strait: over HTTP for serve(), or over the stream of a worker.
// A save is sent as bytes, so that a send again is the same bytes.
type Transport interface {
	// Save sends one save request and returns the status and the body of the answer. An error means
	// that no answer came.
	Save(ctx context.Context, body []byte) (status int, answer []byte, err error)
	// Steps reads a page of a journal.
	Steps(ctx context.Context, query url.Values) (*Page, error)
	// Upload stores a large value of the run.
	Upload(ctx context.Context, value []byte) (*ValueRef, error)
	// Download reads a large value. It checks the size and the hash.
	Download(ctx context.Context, ref *ValueRef) ([]byte, error)
}

// HTTPTransport is the Transport of serve(): the routes under /sdk/v1/runs/{run_id}, with the run
// token of the call. It never logs the token.
type HTTPTransport struct {
	API    string
	Client *http.Client
	RunID  string
	Token  string
}

var _ Transport = (*HTTPTransport)(nil)

var errValueMismatch = errors.New("the value does not have the size or hash of its reference")

func (t *HTTPTransport) Save(ctx context.Context, body []byte) (status int, answer []byte, err error) {
	resp, err := t.do(ctx, http.MethodPost, t.runURL("steps"), body, http.Header{"Content-Type": {contentTypeJSON}})
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	answer, err = io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return 0, nil, fmt.Errorf("workflowclient: read the answer to a save: %w", err)
	}
	if len(answer) > maxAnswerBytes {
		return 0, nil, errors.New("workflowclient: the answer to a save is too large")
	}
	return resp.StatusCode, answer, nil
}

func (t *HTTPTransport) Steps(ctx context.Context, query url.Values) (*Page, error) {
	resp, err := t.do(ctx, http.MethodGet, t.runURL("steps")+"?"+query.Encode(), nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return nil, fmt.Errorf("workflowclient: read a page of the journal: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{status: resp.StatusCode, body: body}
	}
	var page Page
	if err := decode(body, &page); err != nil {
		return nil, fmt.Errorf("workflowclient: a page of the journal: %w", err)
	}
	return &page, nil
}

func (t *HTTPTransport) Upload(ctx context.Context, value []byte) (*ValueRef, error) {
	sum := sha256.Sum256(value)
	header := http.Header{
		"Content-Type":        {"application/octet-stream"},
		"Strait-Value-Sha256": {hex.EncodeToString(sum[:])},
	}
	resp, err := t.do(ctx, http.MethodPost, t.runURL("values"), value, header)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, fmt.Errorf("workflowclient: read the answer to an upload: %w", err)
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return nil, &statusError{status: resp.StatusCode, body: body}
	}
	var ref ValueRef
	if err := decode(body, &ref); err != nil {
		return nil, fmt.Errorf("workflowclient: the answer to an upload: %w", err)
	}
	return &ref, nil
}

func (t *HTTPTransport) Download(ctx context.Context, ref *ValueRef) ([]byte, error) {
	resp, err := t.do(ctx, http.MethodGet, t.runURL("values", path.Base(ref.Key)), nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{status: resp.StatusCode}
	}
	value, err := io.ReadAll(io.LimitReader(resp.Body, maxValueBytes+1))
	if err != nil {
		return nil, fmt.Errorf("workflowclient: read a value: %w", err)
	}
	if err := checkValue(ref, value); err != nil {
		return nil, err
	}
	return value, nil
}

func (t *HTTPTransport) runURL(parts ...string) string {
	return t.API + path.Join(append([]string{"/sdk/v1/runs", url.PathEscape(t.RunID)}, parts...)...)
}

func (t *HTTPTransport) do(ctx context.Context, method, target string, body []byte, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("workflowclient: build request: %w", err)
	}
	maps.Copy(req.Header, header)
	req.Header.Set("Authorization", "Bearer "+t.Token)
	req.Header.Set(headerProtocol, Version)
	resp, err := t.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("workflowclient: %s %s: %w", method, req.URL.Path, err)
	}
	return resp, nil
}

// checkValue compares a value with its reference.
func checkValue(ref *ValueRef, value []byte) error {
	sum := sha256.Sum256(value)
	if int64(len(value)) != ref.Size || hex.EncodeToString(sum[:]) != ref.SHA256 {
		return errValueMismatch
	}
	return nil
}

// statusError is an answer of Strait that is not a success.
type statusError struct {
	status int
	body   []byte
}

func (e *statusError) Error() string {
	return "workflowclient: Strait answered " + strconv.Itoa(e.status)
}
