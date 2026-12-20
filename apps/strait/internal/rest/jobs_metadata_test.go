package rest

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/clickhouse"
	"strait/internal/domain"
)

func TestEnqueueJobMetadata_WithExporter(t *testing.T) {
	t.Parallel()
	exporter := clickhouse.NewExporter(&clickhouse.Client{}, clickhouse.ExporterConfig{
		Enabled:   true,
		BatchSize: 100,
	}, slog.Default())

	srv := &Server{chExporter: exporter}

	job := &domain.Job{
		ID:        "job-1",
		ProjectID: "proj-1",
		Slug:      "my-job",
	}

	srv.enqueueJobMetadata(job)
	assert.Equal(t, 1, exporter.
		PendingCount())
}

func TestEnqueueJobMetadata_NilExporter(t *testing.T) {
	t.Parallel()
	srv := &Server{chExporter: nil}

	// Should not panic with nil exporter.
	srv.enqueueJobMetadata(&domain.Job{
		ID:        "job-1",
		ProjectID: "proj-1",
		Slug:      "my-job",
	})
}

func TestEnqueueJobMetadata_NilJob(t *testing.T) {
	t.Parallel()
	exporter := clickhouse.NewExporter(&clickhouse.Client{}, clickhouse.ExporterConfig{
		Enabled:   true,
		BatchSize: 100,
	}, slog.Default())

	srv := &Server{chExporter: exporter}

	// Should not panic with nil job.
	srv.enqueueJobMetadata(nil)
	assert.Equal(t, 0, exporter.
		PendingCount())
}

func TestEnqueueJobMetadata_MultipleJobs(t *testing.T) {
	t.Parallel()
	exporter := clickhouse.NewExporter(&clickhouse.Client{}, clickhouse.ExporterConfig{
		Enabled:   true,
		BatchSize: 100,
	}, slog.Default())

	srv := &Server{chExporter: exporter}

	for i, slug := range []string{"job-a", "job-b", "job-c"} {
		srv.enqueueJobMetadata(&domain.Job{
			ID:        "job-" + string(rune('1'+i)),
			ProjectID: "proj-1",
			Slug:      slug,
		})
	}
	assert.Equal(t, 3, exporter.
		PendingCount())
}
