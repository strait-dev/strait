package worker

import (
	"context"
	"testing"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

func BenchmarkPoolSubmit(b *testing.B) {
	p := NewPool(4)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		p.Submit(ctx, func() {})
	}

	b.StopTimer()
	_ = p.Shutdown(context.Background())
}

func BenchmarkValidateEndpointURL(b *testing.B) {
	endpoint := "https://example.com/webhook"

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if err := validateEndpointURL(endpoint); err != nil {
			b.Fatalf("validateEndpointURL() error = %v", err)
		}
	}
}

func BenchmarkEndpointStateKey(b *testing.B) {
	projectID := "project-0123456789abcdef"
	endpoint := "https://example.com/webhook?tenant=project-0123456789abcdef"

	b.ReportAllocs()
	for b.Loop() {
		key := dispatch.EndpointKey(projectID, endpoint)
		if key == "" {
			b.Fatal("EndpointKey returned empty key")
		}
	}
}

func BenchmarkBuildDispatchHeadersWithSecrets(b *testing.B) {
	run := &domain.JobRun{ProjectID: testProjectID,
		ID:      "run-1",
		JobID:   "job-1",
		Attempt: 1,
		Payload: []byte(`{"ok":true}`),
	}
	secrets := make([]domain.JobSecret, 16)
	for i := range secrets {
		secrets[i] = domain.JobSecret{
			SecretKey: "SECRET_" + string(rune('A'+i)),
			Value:     domain.NewSecretValue([]byte("value")),
		}
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		headers := buildDispatchHeaders(run, secrets, nil)
		if len(headers) != len(secrets) {
			b.Fatalf("buildDispatchHeaders() returned %d headers, want %d", len(headers), len(secrets))
		}
	}
}
