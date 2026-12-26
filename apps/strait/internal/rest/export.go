package rest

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
	"strait/internal/publicid"
	"strait/internal/store"
)

const maxExportWindowDays = 90

type ExportJobsInput struct {
	Format string `query:"format" enum:"json,ndjson" doc:"json when it is not given"`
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
			return write(redactedJob(job))
		})
	}
	if format != wordNDJSON {
		setAttachmentHeaders(w, mediaTypeJSON, "jobs.json")
		if err := streamJSON(w, flusher, canFlush, stream); err != nil {
			slog.ErrorContext(ctx, "export stream interrupted", "type", "jobs", fieldProjectID, projectIDFromContext(ctx), fieldError, err)
		}
		return
	}
	setAttachmentHeaders(w, mediaTypeNDJSON, "jobs.ndjson")
	if err := stream(ndjsonWriter(w)); err != nil {
		slog.ErrorContext(ctx, "export stream interrupted", "type", "jobs", fieldProjectID, projectIDFromContext(ctx), fieldError, err)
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
		if err := enc.Encode(publicAnswer(v)); err != nil {
			return err
		}
		if canFlush {
			flusher.Flush()
		}
		return nil
	}
}

type ExportRunsInput struct {
	Format string `query:"format" enum:"json,ndjson,csv" doc:"json when it is not given"`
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
		slog.ErrorContext(ctx, "export stream interrupted", "type", "runs", fieldFormat, format, fieldProjectID, projectIDFromContext(ctx), fieldError, err)
	}
	switch format {
	case wordCSV:
		setAttachmentHeaders(w, mediaTypeCSV, "runs.csv")
		cw := csv.NewWriter(w)
		if err := cw.Write([]string{"id", fieldJobID, fieldStatus, "attempt", fieldTriggeredBy, fieldCreatedAt, fieldStartedAt, fieldFinishedAt, fieldError}); err != nil {
			interrupted(err)
			return
		}
		if err := stream(func(run *domain.JobRun) error { return cw.Write(runCSVRow(run)) }); err != nil {
			interrupted(err)
		}
		cw.Flush()
		if err := cw.Error(); err != nil {
			interrupted(err)
		}
		if canFlush {
			flusher.Flush()
		}
	case wordNDJSON:
		setAttachmentHeaders(w, mediaTypeNDJSON, "runs.ndjson")
		write := ndjsonWriter(w)
		if err := stream(func(run *domain.JobRun) error { return write(run) }); err != nil {
			interrupted(err)
		}
	default:
		setAttachmentHeaders(w, mediaTypeJSON, "runs.json")
		if err := streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return stream(func(run *domain.JobRun) error { return write(run) })
		}); err != nil {
			interrupted(err)
		}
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
		sanitizeCSVCell(publicid.Encode(domain.IDPrefixRun, run.ID)), sanitizeCSVCell(publicid.Encode(domain.IDPrefixJob, run.JobID)), sanitizeCSVCell(string(run.Status)), strconv.Itoa(run.Attempt),
		sanitizeCSVCell(run.TriggeredBy), run.CreatedAt.Format(time.RFC3339Nano),
		optional(run.StartedAt), optional(run.FinishedAt), sanitizeCSVCell(run.Error),
	}
}

type ExportPipelinesInput struct {
	Format string `query:"format" enum:"json,ndjson" doc:"json when it is not given"`
}
type ExportPipelinesOutput struct{ Body any }

func (s *Server) handleExportPipelines(ctx context.Context, input *ExportPipelinesInput) (*ExportPipelinesOutput, error) {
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

	s.writePipelineExport(ctx, w, scope, format)

	s.emitAuditEvent(ctx, domain.AuditActionPipelinesExported, fieldPipeline, "", map[string]any{
		fieldFormat:    format,
		fieldProjectID: projectID,
	})

	return nil, nil //nolint:nilnil // response has already been streamed to the Huma response writer
}

// writePipelineExport streams the pipelines of the scope as JSON or NDJSON.
func (s *Server) writePipelineExport(ctx context.Context, w http.ResponseWriter, scope store.TenantScope, format string) {
	interrupted := func(err error) {
		slog.ErrorContext(ctx, "export stream interrupted", "type", "pipelines", fieldProjectID, projectIDFromContext(ctx), fieldError, err)
	}
	switch format {
	case wordNDJSON:
		setAttachmentHeaders(w, mediaTypeNDJSON, "pipelines.ndjson")
		write := ndjsonWriter(w)
		if err := s.exportStore().StreamPipelinesScoped(ctx, scope, func(wf *domain.Pipeline) error {
			return write(newPipeline(wf))
		}); err != nil {
			interrupted(err)
		}
	default:
		setAttachmentHeaders(w, mediaTypeJSON, "pipelines.json")
		flusher, canFlush := w.(http.Flusher)
		if err := streamJSON(w, flusher, canFlush, func(write func(any) error) error {
			return s.exportStore().StreamPipelinesScoped(ctx, scope, func(wf *domain.Pipeline) error {
				return write(newPipeline(wf))
			})
		}); err != nil {
			interrupted(err)
		}
	}
}

// streamJSON writes a JSON array by streaming individual objects. A write or
// iteration failure returns without the closing bracket, so a truncated export
// is never presented as a complete JSON document.
func streamJSON(w io.Writer, flusher http.Flusher, canFlush bool, iterate func(write func(any) error) error) error {
	if _, err := w.Write([]byte("[")); err != nil {
		return fmt.Errorf("write export start: %w", err)
	}
	first := true
	if err := iterate(func(item any) error {
		b, err := json.Marshal(publicAnswer(item))
		if err != nil {
			return fmt.Errorf("marshal export item: %w", err)
		}
		if !first {
			if _, err := w.Write([]byte(",")); err != nil {
				return fmt.Errorf("write export separator: %w", err)
			}
		}
		first = false
		if _, err := w.Write(b); err != nil {
			return fmt.Errorf("write export item: %w", err)
		}
		if canFlush {
			flusher.Flush()
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := w.Write([]byte("]")); err != nil {
		return fmt.Errorf("write export end: %w", err)
	}
	if canFlush {
		flusher.Flush()
	}
	return nil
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
