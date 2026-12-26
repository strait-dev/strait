package rest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"
	"unicode"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/crypto/hkdf"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

const maxExportWindow = 90 * 24 * time.Hour

// defaultMaxExportRows is the fallback row cap used when neither a
// per-project override (project_settings.audit_export_row_cap) nor a
// server default (config.AuditExportRowCapDefault) is configured. If
// the stream hits the effective cap, the JSON/CSV/NDJSON writer emits
// a trailing marker with the number exported and the cursor of the next
// page, and terminates cleanly.
//
// Tests that need a smaller cap should set config.AuditExportRowCapDefault
// on the server config rather than overriding this constant.
const defaultMaxExportRows int64 = 1_000_000

// resolveExportRowCap returns the row cap to apply to this export. The
// precedence is per-project override > configured default > package
// default. 0 at any level means "fall through to the next tier".
func (s *Server) resolveExportRowCap(ctx context.Context, projectID string) int64 {
	if rowCap, err := s.auditStore().GetAuditExportRowCap(ctx, projectID); err == nil && rowCap > 0 {
		return rowCap
	}
	if s.config != nil && s.config.AuditExportRowCapDefault > 0 {
		return s.config.AuditExportRowCapDefault
	}
	return defaultMaxExportRows
}

// maxExportsPerProjectPerHour caps how many exports a single project
// can issue per hour. This is a DoS + data-leak rate limit: a
// compromised key with audit:export scope is bounded by this budget.
const maxExportsPerProjectPerHour = 10

type ExportAuditEventsInput struct {
	From         string `query:"from"`
	To           string `query:"to"`
	Format       string `query:"format" enum:"json,ndjson,csv" doc:"json when it is not given"`
	ActorID      string `query:"actor_id"`
	ResourceType string `query:"resource_type"`
	Cursor       string `query:"cursor" doc:"The next value of a capped export, to continue it"`
}

// ExportAuditEventsOutput uses any Body because the handler streams raw CSV/NDJSON/JSON
// directly to the response writer. A nil return signals that the response was already written.
type ExportAuditEventsOutput struct {
	Body any
}

//nolint:gocognit,gocyclo,maintidx,cyclop // Access, rate limit and signing checks of the audit export stay in one place.
func (s *Server) handleExportAuditEvents(ctx context.Context, input *ExportAuditEventsInput) (*ExportAuditEventsOutput, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if environmentIDFromContext(ctx) != "" {
		return nil, huma.Error403Forbidden("audit export requires a project-wide key")
	}

	// Rate limit: 10 exports per project per hour. Protects against a
	// compromised key with audit:export scope exfiltrating the log.
	// Uses AllowStrict (fail-closed): if Redis is down, deny the request
	// rather than silently pass it through. A downed rate-limit service
	// must not open the door for a compromised key to bulk-export the log.
	if s.rateLimiter == nil {
		slog.Error("audit export rate limiter is not configured; denying request", fieldProjectID, projectID)
		return nil, huma.Error503ServiceUnavailable("rate limit service unavailable, please retry")
	}
	rlKey := "audit_export:" + projectID
	result, rlErr := s.rateLimiter.AllowStrict(ctx, rlKey, maxExportsPerProjectPerHour, time.Hour)
	if rlErr != nil {
		slog.Error("audit export rate limit check failed, denying request", fieldProjectID, projectID, fieldError, rlErr)
		return nil, huma.Error503ServiceUnavailable("rate limit service unavailable, please retry")
	}
	if !result.Allowed {
		return nil, huma.Error429TooManyRequests(
			fmt.Sprintf("audit export rate limit exceeded: max %d exports/hour/project", maxExportsPerProjectPerHour))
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
	if to.Sub(from) > maxExportWindow {
		return nil, huma.Error400BadRequest("export window must not exceed 90 days")
	}

	format, err := normalizeExportFormat(input.Format, true, "format must be one of: json, csv, ndjson")
	if err != nil {
		return nil, err
	}
	if input.Cursor != "" {
		if err := record.ParseCursor(input.Cursor); err != nil {
			return nil, huma.Error400BadRequest("cursor must be the next value of an earlier export")
		}
	}

	w := responseWriterFromContext(ctx)
	r := requestFromContext(ctx)
	if w == nil || r == nil {
		return nil, huma.Error500InternalServerError("internal error")
	}

	auditDetails := map[string]any{
		fieldFrom:              input.From,
		"to":                   input.To,
		fieldFormat:            format,
		"filter_actor":         input.ActorID,
		"filter_resource_type": input.ResourceType,
		"cursor":               input.Cursor,
	}
	if err := s.createRequiredAuditEvent(ctx, domain.AuditActionAuditExported, "audit", projectID, auditDetails); err != nil {
		slog.Warn("failed to create required audit export event", fieldProjectID, projectID, fieldError, err)
		if s.metrics != nil && s.metrics.AuditEventsDropped != nil {
			s.metrics.AuditEventsDropped.Add(ctx, 1,
				metric.WithAttributes(attribute.String(fieldReason, "required_write_failed")))
		}
		return nil, internalError("failed to record audit export", err)
	}

	// Derive HMAC signing key if configured. InternalSecret (INTERNAL_SECRET)
	// is the correct source key: it is the platform auth key, which is the
	// appropriate material for signing audit exports. SecretEncryptionKey is
	// the envelope encryption key for secrets storage and must not be used
	// here: using the wrong key would tie export integrity to a key intended
	// for a different purpose.
	var mac hash.Hash
	signingEnabled := s.config.InternalSecret != ""
	if signingEnabled {
		signingKey, keyErr := deriveAuditSigningKey([]byte(s.config.InternalSecret))
		if keyErr != nil {
			return nil, internalError("internal error", keyErr)
		}
		mac = hmac.New(sha256.New, signingKey)
	}

	rowCap := s.resolveExportRowCap(ctx, projectID)
	page := record.ExportRequest{
		ActorID:      input.ActorID,
		ResourceType: input.ResourceType,
		From:         from,
		To:           to,
		Cursor:       input.Cursor,
		Limit:        rowCap,
	}

	if signingEnabled {
		// Spool signed exports to a temporary file so the HMAC is delivered as a
		// normal response header. HTTP trailers, the only standards-compliant way
		// to sign a streamed body, are silently dropped by buffering reverse
		// proxies (nginx proxy_buffering on, ALB, CloudFront), which would strip
		// the integrity signature. Buffering in memory would let one export hold
		// an unbounded body in the process; the file also lets a mid-stream
		// failure surface as a real 500 instead of a truncated, wrongly-signed
		// body.
		tmp, tmpErr := os.CreateTemp("", "strait-audit-export-*")
		if tmpErr != nil {
			return nil, internalError("failed to prepare audit export", tmpErr)
		}
		defer func() {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}()
		written, err := s.streamAuditByFormat(ctx, format, io.MultiWriter(tmp, mac), nil, false, projectID, page)
		if err != nil {
			return nil, internalError("failed to generate audit export", fmt.Errorf("format %v after %d rows: %w", format, written.Count, err))
		}
		if _, seekErr := tmp.Seek(0, io.SeekStart); seekErr != nil {
			return nil, internalError("failed to read audit export", seekErr)
		}
		sig := hex.EncodeToString(mac.Sum(nil)) //nolint:nilaway // mac is set whenever signingEnabled is true
		w.Header().Set("X-Audit-Signature", "sha256="+sig)
		setExportFormatHeaders(w, format)
		if _, werr := io.Copy(w, tmp); werr != nil {
			slog.Warn("audit export write error", "err", werr, fieldProjectID, projectID)
		}
		s.emitExportCappedIfNeeded(ctx, written, projectID, rowCap)
		return noBody[ExportAuditEventsOutput]()
	}

	// Unsigned exports stream directly: there is no integrity header to deliver,
	// so incremental flushing and lower memory use win.
	setExportFormatHeaders(w, format)
	flusher, canFlush := w.(http.Flusher)
	written, err := s.streamAuditByFormat(ctx, format, w, flusher, canFlush, projectID, page)
	if err != nil {
		// Headers already sent; we cannot surface a new status code. Log with
		// enough context to correlate a truncated payload report with the
		// server-side failure.
		slog.Warn("audit export stream error after headers",
			"err", err, fieldProjectID, projectID, fieldFormat, format,
			"rows_written", written.Count)
	}
	s.emitExportCappedIfNeeded(ctx, written, projectID, rowCap)

	// Return nil to signal that the response was already written.
	return noBody[ExportAuditEventsOutput]()
}

// emitExportCappedIfNeeded records the audit-export-capped event and metric when
// an export hit the row cap.
func (s *Server) emitExportCappedIfNeeded(ctx context.Context, page record.ExportPage, projectID string, rowCap int64) {
	if page.Next == "" {
		return
	}
	s.emitAuditEvent(context.WithoutCancel(ctx), domain.AuditActionAuditExportCapped, "audit", projectID, map[string]any{
		"exported": page.Count,
		"cap":      rowCap,
	})
	if s.metrics != nil && s.metrics.AuditEventsExportCapped != nil {
		s.metrics.AuditEventsExportCapped.Add(ctx, 1)
	}
}

// setExportFormatHeaders writes Content-Type and Content-Disposition headers
// for the chosen export format.
func setExportFormatHeaders(w http.ResponseWriter, format string) {
	switch format {
	case wordCSV:
		w.Header().Set("Content-Type", mediaTypeCSV)
		w.Header().Set("Content-Disposition", "attachment; filename=audit-events.csv")
	case wordNDJSON:
		w.Header().Set("Content-Type", mediaTypeNDJSON)
		w.Header().Set("Content-Disposition", "attachment; filename=audit-events.ndjson")
	default:
		w.Header().Set("Content-Type", mediaTypeJSON)
		w.Header().Set("Content-Disposition", "attachment; filename=audit-events.json")
	}
}

// streamAuditByFormat dispatches to the correct per-format streaming writer.
func (s *Server) streamAuditByFormat(ctx context.Context, format string, out io.Writer, flusher http.Flusher, canFlush bool, projectID string, page record.ExportRequest) (record.ExportPage, error) {
	switch format {
	case wordCSV:
		return s.streamAuditCSV(ctx, out, flusher, canFlush, projectID, page)
	case wordNDJSON:
		return s.streamAuditNDJSON(ctx, out, flusher, canFlush, projectID, page)
	default:
		return s.streamAuditJSON(ctx, out, flusher, canFlush, projectID, page)
	}
}

// exportRecord reads one page of the project's Record.
func (s *Server) exportRecord(ctx context.Context, projectID string, page record.ExportRequest, fn func(*domain.AuditEvent) error) (record.ExportPage, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return record.ExportPage{}, err
	}
	return record.New(s.auditStore()).Export(ctx, scope, page, fn)
}

// exportFlushInterval controls how often streaming exports call
// http.Flusher.Flush(). Flushing on every row keeps the client's first-
// byte latency low but pays a syscall per row; at 1M rows that is
// 1M Write() + 1M Flush() round trips against the TCP stack with no
// batching benefit. The interval strikes a balance: the client sees
// the first batch immediately and then fresh data at most
// (interval * per-row CPU + DB time) apart, while the server amortizes
// socket writes.
const exportFlushInterval = 1000

func (s *Server) streamAuditCSV(ctx context.Context, w io.Writer, flusher http.Flusher, canFlush bool, projectID string, page record.ExportRequest) (record.ExportPage, error) {
	cw := csv.NewWriter(w)
	header := []string{"id", fieldProjectID, "actor_id", "actor_type", "action", fieldResourceType, fieldResourceID, "details", fieldCreatedAt, "remote_ip", "user_agent", fieldRequestID, "trace_id", "schema_version", "seq", "previous_hash", "entry_hash", "signature"}
	if err := cw.Write(header); err != nil {
		return record.ExportPage{}, fmt.Errorf("write csv header: %w", err)
	}

	exported := 0
	written, err := s.exportRecord(ctx, projectID, page, func(ev *domain.AuditEvent) error {
		if err := cw.Write(auditCSVRow(ev)); err != nil {
			return fmt.Errorf("write csv row: %w", err)
		}
		exported++
		if canFlush && exported%exportFlushInterval == 0 {
			cw.Flush()
			if err := cw.Error(); err != nil {
				return fmt.Errorf("flush csv rows: %w", err)
			}
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		return written, err
	}
	if written.Next != "" {
		// A sentinel row: the marker, the number exported and the next cursor.
		marker := make([]string, len(header))
		marker[0], marker[1], marker[2] = "_capped", strconv.Itoa(written.Count), written.Next
		_ = cw.Write(marker)
	}

	cw.Flush()
	if canFlush {
		flusher.Flush() //nolint:nilaway // flusher is used only under canFlush
	}
	return written, cw.Error()
}

// auditCSVRow is one event in the column order of the export header.
func auditCSVRow(ev *domain.AuditEvent) []string {
	return []string{
		sanitizeCSVCell(ev.ID),
		sanitizeCSVCell(ev.ProjectID),
		sanitizeCSVCell(ev.ActorID),
		sanitizeCSVCell(ev.ActorType),
		sanitizeCSVCell(ev.Action),
		sanitizeCSVCell(ev.ResourceType),
		sanitizeCSVCell(ev.ResourceID),
		sanitizeCSVCell(string(ev.Details)),
		ev.CreatedAt.Format(time.RFC3339Nano),
		sanitizeCSVCell(ev.RemoteIP),
		sanitizeCSVCell(ev.UserAgent),
		sanitizeCSVCell(ev.RequestID),
		sanitizeCSVCell(ev.TraceID),
		strconv.FormatUint(uint64(ev.SchemaVersion), 10),
		strconv.FormatInt(ev.Seq, 10),
		sanitizeCSVCell(ev.PreviousHash),
		sanitizeCSVCell(ev.EntryHash),
		sanitizeCSVCell(ev.Signature),
	}
}

func (s *Server) streamAuditNDJSON(ctx context.Context, w io.Writer, flusher http.Flusher, canFlush bool, projectID string, page record.ExportRequest) (record.ExportPage, error) {
	enc := json.NewEncoder(w)
	exported := 0

	written, err := s.exportRecord(ctx, projectID, page, func(ev *domain.AuditEvent) error {
		if err := enc.Encode(ev); err != nil {
			return fmt.Errorf("encode ndjson row: %w", err)
		}
		exported++
		if canFlush && exported%exportFlushInterval == 0 {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		return written, err
	}
	if written.Next != "" {
		_ = enc.Encode(exportCapMarker{Capped: true, Exported: written.Count, Next: written.Next}) //nolint:errchkjson // The page is already streaming; a write error means the client left.
	}
	if canFlush {
		flusher.Flush() //nolint:nilaway // flusher is used only under canFlush
	}
	return written, nil
}

// exportCapMarker is the last item of a page the row cap cut short.
type exportCapMarker struct {
	Capped   bool   `json:"_capped"` //nolint:tagliatelle // The marker field is part of the export format.
	Exported int    `json:"exported"`
	Next     string `json:"next"`
}

func sanitizeCSVCell(value string) string {
	if value == "" {
		return value
	}
	// A literal control rune at index 0 (\t \r \n \x00) hides formula
	// triggers further down the cell from a human reviewer but still
	// lets spreadsheets parse the rest. Quote unconditionally; the
	// invisibles-skip pass below would otherwise drop these and miss the
	// danger when no =/+/-/@ follows.
	switch value[0] {
	case '\t', '\r', '\n', '\x00':
		return "'" + value
	}
	// Walk past leading invisible runes \u2014 format chars (Cf: BOM, ZWSP,
	// LRM, RLM, ZWJ, soft hyphen), combining marks, whitespace, and
	// other controls \u2014 and decide based on the first printable rune.
	for _, r := range value {
		if unicode.Is(unicode.Cf, r) || unicode.IsMark(r) ||
			unicode.IsSpace(r) || unicode.IsControl(r) {
			continue
		}
		switch r {
		case '=', '+', '-', '@':
			return "'" + value
		}
		return value
	}
	return value
}

func (s *Server) streamAuditJSON(ctx context.Context, w io.Writer, flusher http.Flusher, canFlush bool, projectID string, page record.ExportRequest) (record.ExportPage, error) {
	if _, err := w.Write([]byte("[")); err != nil {
		return record.ExportPage{}, fmt.Errorf("write json open bracket: %w", err)
	}

	exported := 0
	written, err := s.exportRecord(ctx, projectID, page, func(ev *domain.AuditEvent) error {
		if err := writeAuditJSONElement(w, ev, exported > 0); err != nil {
			return err
		}
		exported++
		if canFlush && exported%exportFlushInterval == 0 {
			flusher.Flush()
		}
		return nil
	})
	if err != nil {
		return written, err
	}
	if written.Next != "" {
		marker, err := json.Marshal(exportCapMarker{Capped: true, Exported: written.Count, Next: written.Next})
		if err != nil {
			return written, fmt.Errorf("marshal cap marker: %w", err)
		}
		if exported > 0 {
			_, _ = w.Write([]byte(","))
		}
		_, _ = w.Write(marker)
	}
	if _, err := w.Write([]byte("]")); err != nil {
		return written, fmt.Errorf("write json close bracket: %w", err)
	}
	if canFlush {
		flusher.Flush() //nolint:nilaway // flusher is used only under canFlush
	}
	return written, nil
}

// writeAuditJSONElement writes one event of the exported array.
func writeAuditJSONElement(w io.Writer, ev *domain.AuditEvent, separated bool) error {
	if separated {
		if _, err := w.Write([]byte(",")); err != nil {
			return fmt.Errorf("write json comma: %w", err)
		}
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal audit event: %w", err)
	}
	if _, err := w.Write(b); err != nil {
		return fmt.Errorf("write json object: %w", err)
	}
	return nil
}

// deriveAuditSigningKey derives a 32-byte signing key from the master key
// using HKDF-SHA256 with the salt "audit-export-signing".
func deriveAuditSigningKey(masterKey []byte) ([]byte, error) {
	hkdfReader := hkdf.New(sha256.New, masterKey, []byte("audit-export-signing"), []byte("strait:v1:audit-export-hmac"))
	derived := make([]byte, 32)
	if _, err := io.ReadFull(hkdfReader, derived); err != nil {
		return nil, fmt.Errorf("hkdf derive: %w", err)
	}
	return derived, nil
}
