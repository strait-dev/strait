package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

const (
	// testRunTokenKey and testSigningSecret are what a call needs to be sent at
	// all: Strait refuses one without a run token or a signature.
	testRunTokenKey   = "test-run-token-key-0123456789abcdef"
	testSigningSecret = "test-endpoint-signing-secret"
)

// withTestSigningSecret gives an HTTP job the secret every saved job has. The
// job is copied so a pointer shared between goroutines is never written.
func withTestSigningSecret(job *domain.Job, err error) (*domain.Job, error) {
	if job == nil || job.EndpointURL == "" || job.EndpointSigningSecret != "" {
		return job, err
	}
	signed := *job
	signed.EndpointSigningSecret = testSigningSecret
	return &signed, err
}

// dispatchToEndpoint makes one executor-metered call to url with test
// credentials and returns the stored form of the answer.
func (e *Executor) dispatchToEndpoint(ctx context.Context, url string, run *domain.JobRun, headers map[string]string) (json.RawMessage, error) {
	target := e.meteredHTTPTarget(&dispatch.HTTPTarget{
		Client:            e.httpClient,
		URL:               url,
		SigningSecret:     testSigningSecret,
		RunTokenKey:       testRunTokenKey,
		RunTokenExpiresAt: time.Now().Add(time.Minute),
		Header:            headers,
	})
	result, err := dispatch.Call(ctx, target, run.Payload, dispatch.Options{
		Key:      "ik_test",
		RunID:    run.ID,
		JobID:    run.JobID,
		Attempt:  run.Attempt,
		Metadata: run.Metadata,
	})
	return result.Output, err
}

// dispatch sends the primary call of run the way an attempt does, without the
// state transitions around it.
func (e *Executor) dispatch(ctx context.Context, job *domain.Job, run *domain.JobRun) error {
	headers, err := e.dispatchHeaders(ctx, job, run)
	if err != nil {
		return err
	}
	target, opts, err := e.httpCall(ctx, job.EndpointURL, job, run, headers)
	if err != nil {
		return err
	}
	_, err = dispatch.Call(ctx, target, run.Payload, opts)
	return err
}

// sentCallHeaders makes the primary call of job without a network and returns
// the headers that would have left.
func sentCallHeaders(exec *Executor, job *domain.Job, run *domain.JobRun) (http.Header, error) {
	var sent http.Header
	original := exec.httpClient
	exec.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent = r.Header.Clone()
		return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{}, Body: http.NoBody}, nil
	})}
	defer func() { exec.httpClient = original }()

	target, opts, err := exec.httpCall(context.Background(), job.EndpointURL, job, run, nil)
	if err != nil {
		return nil, err
	}
	_, err = dispatch.Call(context.Background(), target, run.Payload, opts)
	return sent, err
}
