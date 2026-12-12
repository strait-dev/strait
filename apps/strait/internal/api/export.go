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

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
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

	s.writeJobExport(ctx, w, scope, format)

	s.emitAuditEvent(ctx, domain.AuditActionJobsExported, fieldJob, "", map[string]any{
		fieldFormat:    format,
		fieldProjectID: projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

// writeJobExport streams the jobs of the scope, without their webhook secrets.
func (s *Server) writeJobExport(ctx context.Context, w http.ResponseWriter, scope store.TenantScope, format string) {
	flusher, canFlush := w.(http.Flusher)
	stream := func(write func(any) error) error {
		return s.exportStore().StreamJobsScoped(ctx, scope, func(job *domain.Job) error {
			job.WebhookSecret = ""
			return write(job)
		})
	}
	if format != wordNDJSON {
		setAttachmentHeaders(w, mediaTypeJSON, "jobs.json")
		streamJSON(w, flusher, canFlush, stream)
		return
	}
	setAttachmentHeaders(w, "application/x-ndjson", "jobs.ndjson")
	if err := stream(ndjsonWriter(w)); err != nil {
		slog.Error("export stream interrupted", "type", "jobs", fieldProjectID, projectIDFromContext(ctx), fieldError, err)
	}
}

func setAttachmentHeaders(w http.ResponseWriter, contentType, filename string) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", "attachment; filename="+filename)
}

// ndjsonWriter writes one value to a line and sends it at once.
func ndjsonWriter(w http.ResponseWriter) func(any) error {
	flusher, canFlush := w.(http.Flusher)
	enc := json.NewEncoder(w)
	return func(v any) error {
		if err := enc.Encode(v); err != nil {
			return err
		}
		if canFlush {
			flusher.Flush()
		}
		return nil
	}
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

	from, to, err := parseRunExportWindow(input.From, input.To)
	if err != nil {
		return nil, err
	}

	format, err := normalizeExportFormat(input.Format, true, "format must be one of: json, ndjson, csv")
	if err != nil {
		return nil, err
	}

	w := responseWriterFromContext(ctx)
	if w == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	s.writeRunExport(ctx, w, scope, from, to, format)

	s.emitAuditEvent(ctx, domain.AuditActionRunsExported, "run", "", map[string]any{
		fieldFormat:    format,
		fieldFrom:      input.From,
		"to":           input.To,
		fieldProjectID: projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

func parseRunExportWindow(rawFrom, rawTo string) (from, to time.Time, err error) {
	if rawFrom == "" || rawTo == "" {
		return from, to, huma.Error400BadRequest("both from and to query parameters are required")
	}
	from, err = time.Parse(time.RFC3339, rawFrom)
	if err != nil {
		return from, to, huma.Error400BadRequest("from must be a valid RFC3339 timestamp")
	}
	to, err = time.Parse(time.RFC3339, rawTo)
	if err != nil {
		return from, to, huma.Error400BadRequest("to must be a valid RFC3339 timestamp")
	}
	if from.After(to) {
		return from, to, huma.Error400BadRequest("from must be <= to")
	}
	if to.Sub(from) > time.Duration(maxExportWindowDays)*24*time.Hour {
		return from, to, huma.Error400BadRequest(fmt.Sprintf("export window must not exceed %d days", maxExportWindowDays))
	}
	return from, to, nil
}

func (s *Server) writeRunExport(ctx context.Context, w http.ResponseWriter, scope store.TenantScope, from, to time.Time, format string) {
	flusher, canFlush := w.(http.Flusher)
	stream := func(write func(*domain.JobRun) error) error {
		return s.exportStore().StreamRunsScoped(ctx, scope, from, to, write)
	}
	interrupted := func(err error) {
		slog.Error("export stream interrupted", "type", "runs", fieldFormat, format, fieldProjectID, projectIDFromContext(ctx), fieldError, err)
	}
	switch format {
	case wordCSV:
		setAttachmentHeaders(w, "text/csv", "runs.csv")
		cw := csv.NewWriter(w)
		_ = cw.Write([]string{"id", fieldJobID, fieldStatus, "attempt", fieldTriggeredBy, fieldCreatedAt, fieldStartedAt, fieldFinishedAt, fieldError})
		if err := stream(func(run *domain.JobRun) error { return cw.Write(runCSVRow(run)) }); err != nil {
			interrupted(err)
		}
		cw.Flush()
		if canFlush {
			flusher.Flush()
		}
	case wordNDJSON:
		setAttachmentHeaders(w, "application/x-ndjson", "runs.ndjson")
		write := ndjsonWriter(w)
		if err := stream(func(run *domain.JobRun) error { return write(run) }); err != nil {
			interrupted(err)
		}
	default:
		setAttachmentHeaders(w, mediaTypeJSON, "runs.json")
		streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return stream(func(run *domain.JobRun) error { return write(run) })
		})
	}
}

func runCSVRow(run *domain.JobRun) []string {
	optional := func(at *time.Time) string {
		if at == nil {
			return ""
		}
		return at.Format(time.RFC3339Nano)
	}
	return []string{
		sanitizeCSVCell(run.ID), sanitizeCSVCell(run.JobID), sanitizeCSVCell(string(run.Status)), strconv.Itoa(run.Attempt),
		sanitizeCSVCell(run.TriggeredBy), run.CreatedAt.Format(time.RFC3339Nano),
		optional(run.StartedAt), optional(run.FinishedAt), sanitizeCSVCell(run.Error),
	}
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
	case wordNDJSON:
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=workflows.ndjson")
		enc := json.NewEncoder(w)
		if err := s.exportStore().StreamWorkflowsScoped(ctx, scope, func(wf *domain.Workflow) error {
			if err := enc.Encode(wf); err != nil {
				return err
			}
			if canFlush {
				flusher.Flush()
			}
			return nil
		}); err != nil {
			slog.Error("export stream interrupted", "type", "workflows", fieldProjectID, projectID, fieldError, err)
		}
	default:
		w.Header().Set("Content-Type", mediaTypeJSON)
		w.Header().Set("Content-Disposition", "attachment; filename=workflows.json")
		streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return s.exportStore().StreamWorkflowsScoped(ctx, scope, func(wf *domain.Workflow) error {
				return write(wf)
			})
		})
	}

	s.emitAuditEvent(ctx, domain.AuditActionWorkflowsExported, fieldWorkflow, "", map[string]any{
		fieldFormat:    format,
		fieldProjectID: projectID,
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
	case "json", wordNDJSON:
		return format, nil
	case wordCSV:
		if allowCSV {
			return format, nil
		}
	}

	return "", huma.Error400BadRequest(errorMessage)
}
