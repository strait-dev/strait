package api

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"strait/internal/domain"

	"github.com/danielgtaylor/huma/v2"
)

const maxExportWindowDays = 90

type ExportJobsInput struct {
	Format string `query:"format"`
}
type ExportJobsOutput struct{ Body any }

func (s *Server) handleExportJobs(ctx context.Context, input *ExportJobsInput) (*ExportJobsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}

	format, err := normalizeExportFormat(input.Format, false, "format must be one of: json, ndjson")
	if err != nil {
		return nil, err
	}

	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	flusher, canFlush := w.(http.Flusher)

	// sanitizeJob strips secrets before export serialization.
	sanitizeJob := func(job *domain.Job) {
		job.WebhookSecret = ""
	}

	switch format {
	case "ndjson":
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=jobs.ndjson")
		enc := json.NewEncoder(w)
		if err := s.store.StreamJobsScoped(ctx, scope, func(job *domain.Job) error {
			sanitizeJob(job)
			if err := enc.Encode(job); err != nil {
				return err
			}
			if canFlush {
				flusher.Flush()
			}
			return nil
		}); err != nil {
			slog.Error("export stream interrupted", "type", "jobs", "project_id", projectID, "error", err)
		}
	default:
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Disposition", "attachment; filename=jobs.json")
		streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return s.store.StreamJobsScoped(ctx, scope, func(job *domain.Job) error {
				sanitizeJob(job)
				return write(job)
			})
		})
	}

	s.emitAuditEvent(ctx, domain.AuditActionJobsExported, "job", "", map[string]any{
		"format":     format,
		"project_id": projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

type ExportRunsInput struct {
	Format string `query:"format"`
	From   string `query:"from"`
	To     string `query:"to"`
}
type ExportRunsOutput struct{ Body any }

func (s *Server) handleExportRuns(ctx context.Context, input *ExportRunsInput) (*ExportRunsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}

	if input.From == "" || input.To == "" {
		return nil, huma.Error400BadRequest("both from and to query parameters are required")
	}

	from, err := time.Parse(time.RFC3339, input.From)
	if err != nil {
		return nil, huma.Error400BadRequest("from must be a valid RFC3339 timestamp")
	}
	to, err := time.Parse(time.RFC3339, input.To)
	if err != nil {
		return nil, huma.Error400BadRequest("to must be a valid RFC3339 timestamp")
	}
	if from.After(to) {
		return nil, huma.Error400BadRequest("from must be <= to")
	}
	if to.Sub(from) > time.Duration(maxExportWindowDays)*24*time.Hour {
		return nil, huma.Error400BadRequest(fmt.Sprintf("export window must not exceed %d days", maxExportWindowDays))
	}

	format, err := normalizeExportFormat(input.Format, true, "format must be one of: json, ndjson, csv")
	if err != nil {
		return nil, err
	}

	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	flusher, canFlush := w.(http.Flusher)

	switch format {
	case "csv":
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("Content-Disposition", "attachment; filename=runs.csv")
		cw := csv.NewWriter(w)
		_ = cw.Write([]string{"id", "job_id", "status", "attempt", "triggered_by", "created_at", "started_at", "finished_at", "error"})
		if err := s.store.StreamRunsScoped(ctx, scope, from, to, func(run *domain.JobRun) error {
			startedAt := ""
			if run.StartedAt != nil {
				startedAt = run.StartedAt.Format(time.RFC3339Nano)
			}
			finishedAt := ""
			if run.FinishedAt != nil {
				finishedAt = run.FinishedAt.Format(time.RFC3339Nano)
			}
			return cw.Write([]string{
				sanitizeCSVCell(run.ID), sanitizeCSVCell(run.JobID), sanitizeCSVCell(string(run.Status)), strconv.Itoa(run.Attempt),
				sanitizeCSVCell(run.TriggeredBy), run.CreatedAt.Format(time.RFC3339Nano),
				startedAt, finishedAt, sanitizeCSVCell(run.Error),
			})
		}); err != nil {
			slog.Error("export stream interrupted", "type", "runs", "format", "csv", "project_id", projectID, "error", err)
		}
		cw.Flush()
		if canFlush {
			flusher.Flush()
		}
	case "ndjson":
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=runs.ndjson")
		enc := json.NewEncoder(w)
		if err := s.store.StreamRunsScoped(ctx, scope, from, to, func(run *domain.JobRun) error {
			if err := enc.Encode(run); err != nil {
				return err
			}
			if canFlush {
				flusher.Flush()
			}
			return nil
		}); err != nil {
			slog.Error("export stream interrupted", "type", "runs", "format", "ndjson", "project_id", projectID, "error", err)
		}
	default:
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Disposition", "attachment; filename=runs.json")
		streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return s.store.StreamRunsScoped(ctx, scope, from, to, func(run *domain.JobRun) error {
				return write(run)
			})
		})
	}

	s.emitAuditEvent(ctx, domain.AuditActionRunsExported, "run", "", map[string]any{
		"format":     format,
		"from":       input.From,
		"to":         input.To,
		"project_id": projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

type ExportWorkflowsInput struct {
	Format string `query:"format"`
}
type ExportWorkflowsOutput struct{ Body any }

func (s *Server) handleExportWorkflows(ctx context.Context, input *ExportWorkflowsInput) (*ExportWorkflowsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}

	format, err := normalizeExportFormat(input.Format, false, "format must be one of: json, ndjson")
	if err != nil {
		return nil, err
	}

	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	flusher, canFlush := w.(http.Flusher)

	switch format {
	case "ndjson":
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=workflows.ndjson")
		enc := json.NewEncoder(w)
		if err := s.store.StreamWorkflowsScoped(ctx, scope, func(wf *domain.Workflow) error {
			if err := enc.Encode(wf); err != nil {
				return err
			}
			if canFlush {
				flusher.Flush()
			}
			return nil
		}); err != nil {
			slog.Error("export stream interrupted", "type", "workflows", "project_id", projectID, "error", err)
		}
	default:
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Disposition", "attachment; filename=workflows.json")
		streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return s.store.StreamWorkflowsScoped(ctx, scope, func(wf *domain.Workflow) error {
				return write(wf)
			})
		})
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowsExported, "workflow", "", map[string]any{
		"format":     format,
		"project_id": projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

// streamJSON writes a JSON array by streaming individual objects.
func streamJSON(w io.Writer, flusher http.Flusher, canFlush bool, iterate func(write func(any) error) error) {
	_, _ = w.Write([]byte("["))
	first := true
	_ = iterate(func(item any) error {
		if !first {
			_, _ = w.Write([]byte(","))
		}
		first = false
		b, err := json.Marshal(item)
		if err != nil {
			return err
		}
		_, _ = w.Write(b)
		if canFlush {
			flusher.Flush()
		}
		return nil
	})
	_, _ = w.Write([]byte("]"))
	if canFlush {
		flusher.Flush()
	}
}

func normalizeExportFormat(format string, allowCSV bool, errorMessage string) (string, error) {
	if format == "" {
		return "json", nil
	}

	switch format {
	case "json", "ndjson":
		return format, nil
	case "csv":
		if allowCSV {
			return format, nil
		}
	}

	return "", huma.Error400BadRequest(errorMessage)
}
