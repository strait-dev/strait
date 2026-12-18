package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/jackc/pgx/v5"

	"strait/internal/queue"
	"strait/internal/store"
)

const (
	sentryHeavyTransactionModulo = 100
	maxSentrySanitizeDepth       = 8
	maxSentrySanitizeItems       = 50
)

var (
	// ErrExpectedNotFound marks store misses that are expected control flow.
	// Plain pgx.ErrNoRows is not dropped globally because unexpected missing
	// rows often indicate a real consistency bug.
	ErrExpectedNotFound = errors.New("expected not found")

	// ErrRetryableResolved marks transient failures that already recovered
	// before the event would be sent.
	ErrRetryableResolved = errors.New("retryable transient resolved")
)

// SentryConfig contains the runtime values needed to initialize Sentry.
type SentryConfig struct {
	DSN                     string
	Environment             string
	Release                 string
	TracesSampleRate        float64
	Debug                   bool
	MaxBreadcrumbs          int
	MaxSpans                int
	MaxErrorDepth           int
	StrictTraceContinuation bool

	// Mode, Region and Version tag the events whose capture site set no runtime
	// tags, such as an error log outside a request. An empty Version is the Release.
	Mode    string
	Region  string
	Version string
}

const sentryFlushTimeout time.Duration = 2 * time.Second

// sentryHTTPTimeout bounds one event upload. The SDK sends on its own worker
// goroutine and drops events when its buffer is full, so a slow or dead
// Sentry never blocks a request; this timeout also frees the worker.
const sentryHTTPTimeout = 5 * time.Second

// InitSentry initializes the process-wide Sentry SDK and returns a shutdown
// function. An empty DSN leaves Sentry disabled and returns a no-op shutdown.
func InitSentry(cfg SentryConfig) (func(), error) {
	if cfg.DSN == "" {
		return func() {}, nil
	}
	tracesSampleRate := normalizeSentrySampleRate(cfg.TracesSampleRate)
	if err := sentry.Init(SentryClientOptions(cfg, tracesSampleRate)); err != nil {
		return nil, fmt.Errorf("init sentry: %w", err)
	}
	return func() { sentry.Flush(sentryFlushTimeout) }, nil
}

// EnsureSentryHub returns ctx with an isolated Sentry hub attached.
func EnsureSentryHub(ctx context.Context) context.Context {
	if sentryOff.Load() {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if sentry.GetHubFromContext(ctx) != nil {
		return ctx
	}
	return sentry.SetHubOnContext(ctx, sentry.CurrentHub().Clone())
}

// SentryClientOptions returns the SDK options used by InitSentry. Tests use it
// with a fake transport so classifier behavior is exercised through the SDK.
func SentryClientOptions(cfg SentryConfig, tracesSampleRate float64) sentry.ClientOptions {
	tracesSampleRate = normalizeSentrySampleRate(tracesSampleRate)
	runtime := SentryRuntime{Mode: cfg.Mode, Region: cfg.Region, Version: firstNonEmpty(cfg.Version, cfg.Release)}
	limiter := newSentryLimiter()
	opts := sentry.ClientOptions{
		Dsn:              cfg.DSN,
		Environment:      cfg.Environment,
		Release:          cfg.Release,
		Debug:            cfg.Debug,
		AttachStacktrace: true,
		SampleRate:       1.0,
		EnableTracing:    tracesSampleRate > 0,
		BeforeSend: func(event *sentry.Event, hint *sentry.EventHint) *sentry.Event {
			return beforeSend(event, hint, runtime, limiter)
		},
		BeforeSendTransaction:   BeforeSendTransaction,
		BeforeBreadcrumb:        BeforeBreadcrumb,
		MaxBreadcrumbs:          cfg.MaxBreadcrumbs,
		MaxSpans:                cfg.MaxSpans,
		MaxErrorDepth:           cfg.MaxErrorDepth,
		PropagateTraceparent:    true,
		StrictTraceContinuation: cfg.StrictTraceContinuation,
		HTTPClient:              &http.Client{Timeout: sentryHTTPTimeout},
	}
	if tracesSampleRate > 0 {
		opts.TracesSampler = SentryTracesSampler(tracesSampleRate)
	}
	return opts
}

// SentryTracesSampler drops known high-volume transactions before they are
// sent and otherwise applies the configured global sample rate. It deliberately
// ignores the upstream parent sampling decision: HTTP/gRPC trace headers are
// client-controlled at Strait's edge, so letting ParentSampled force 0% or
// 100% would allow callers to override our local telemetry budget.
func SentryTracesSampler(sampleRate float64) sentry.TracesSampler {
	sampleRate = normalizeSentrySampleRate(sampleRate)
	return func(ctx sentry.SamplingContext) float64 {
		if ctx.Span != nil && isHeavyTransactionName(ctx.Span.Name) &&
			stableModulo(ctx.Span.Name, sentryHeavyTransactionModulo) != 0 {
			return 0
		}
		return sampleRate
	}
}

func normalizeSentrySampleRate(rate float64) float64 {
	if rate < 0 {
		return 0
	}
	if rate > 1 {
		return 1
	}
	return rate
}

// BeforeSend applies Strait's event filter, tags and redaction policy. The client that
// SentryClientOptions describes also knows the process and limits each group of events.
func BeforeSend(event *sentry.Event, hint *sentry.EventHint) *sentry.Event {
	return beforeSend(event, hint, SentryRuntime{}, nil)
}

// beforeSend prepares an event, or drops it. The limiter comes after the filter, so an
// expected error takes no place in its group, and before the redaction, the costly part.
func beforeSend(event *sentry.Event, hint *sentry.EventHint, runtime SentryRuntime, limiter *sentryLimiter) *sentry.Event {
	if event == nil {
		return nil
	}
	if shouldDropSentryEvent(event, hint) {
		return nil
	}
	ApplySentryFingerprint(event, hint)
	ApplySentryErrorTags(event, hint)
	if limiter != nil && !limiter.allow(event) {
		return nil
	}
	fillEventTags(event, hint, runtime)
	sanitizeSentryEvent(event)
	return event
}

// BeforeSendTransaction is the final transaction safety filter. TracesSampler
// handles primary sampling; this hook preserves deterministic heavy-route
// filtering and redaction for transactions that still reach send time.
func BeforeSendTransaction(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
	if event == nil {
		return nil
	}
	if isHeavyTransaction(event) && stableModulo(event.Transaction, sentryHeavyTransactionModulo) != 0 {
		return nil
	}
	sanitizeSentryEvent(event)
	return event
}

// BeforeBreadcrumb applies the same redaction policy to every breadcrumb,
// including breadcrumbs emitted by SDK integrations.
func BeforeBreadcrumb(breadcrumb *sentry.Breadcrumb, _ *sentry.BreadcrumbHint) *sentry.Breadcrumb {
	return sanitizeSentryBreadcrumb(breadcrumb)
}

// MarkExpectedNotFound wraps err so BeforeSend can drop it as expected control
// flow. Use this for API/store paths that already map to 404 or benign misses.
func MarkExpectedNotFound(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrExpectedNotFound, err)
}

// MarkRetryableResolved wraps a transient err that was already retried
// successfully and should not page Sentry.
func MarkRetryableResolved(err error) error {
	if err == nil {
		return nil
	}
	return errors.Join(ErrRetryableResolved, err)
}

// SentryHandler wraps an slog.Handler and sends Error-level records to Sentry.
type SentryHandler struct {
	inner slog.Handler
}

// NewSentryHandler creates a new SentryHandler wrapping the given handler.
func NewSentryHandler(inner slog.Handler) *SentryHandler {
	return &SentryHandler{inner: inner}
}

func (h *SentryHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *SentryHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &SentryHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h *SentryHandler) WithGroup(name string) slog.Handler {
	return &SentryHandler{inner: h.inner.WithGroup(name)}
}

func (h *SentryHandler) Handle(ctx context.Context, r slog.Record) error {
	// Always delegate to the inner handler first (stdout logging).
	err := h.inner.Handle(ctx, r)

	// Only send Error-level and above to Sentry.
	if r.Level < slog.LevelError {
		return err
	}

	if hub := sentry.GetHubFromContext(ctx); hub != nil {
		hub.WithScope(func(scope *sentry.Scope) {
			setSentrySpanTags(ctx, scope)
			captureErr := configureSentryLogScope(scope, r)
			if captureErr != nil {
				hub.CaptureException(captureErr)
			} else {
				hub.CaptureMessage(r.Message)
			}
		})
		return err
	}

	sentry.WithScope(func(scope *sentry.Scope) {
		setSentrySpanTags(ctx, scope)
		captureErr := configureSentryLogScope(scope, r)
		if captureErr != nil {
			sentry.CaptureException(captureErr)
		} else {
			sentry.CaptureMessage(r.Message)
		}
	})

	return err
}

func configureSentryLogScope(scope *sentry.Scope, r slog.Record) error {
	scope.SetLevel(sentry.LevelError)

	var captureErr error
	extra := sentry.Context{}
	r.Attrs(func(a slog.Attr) bool {
		key := a.Key
		val := fmt.Sprintf("%v", a.Value.Any())

		if key == "error" {
			if e, ok := a.Value.Any().(error); ok {
				captureErr = e
			}
		}

		val = SanitizeValue(key, val)

		if tag, ok := SentryTagFromString(key); ok {
			SetSentryTag(scope, tag, val)
		} else {
			extra[key] = val
		}
		return true
	})
	if len(extra) > 0 {
		scope.SetContext("extra", extra)
	}
	return captureErr
}

// SanitizeValue redacts values for keys that commonly hold secrets,
// and scrubs patterns in error messages that look like connection strings or tokens.
func SanitizeValue(key, val string) string {
	sensitiveKeys := []string{
		"password", "secret", "token", "dsn", "key", "authorization",
		"credential", "auth_config",
	}
	lowerKey := strings.ToLower(key)
	for _, sk := range sensitiveKeys {
		if strings.Contains(lowerKey, sk) {
			return "[REDACTED]"
		}
	}

	return ScrubSecrets(val)
}

// secretPattern is a redaction regexp and a cheap test that the string can hold
// a match at all. Running a regexp allocates its matcher even when nothing
// matches, and almost every string a breadcrumb or tag carries holds no secret,
// so each guard is an exact necessary condition for its pattern: it never
// skips a string the pattern would have changed.
type secretPattern struct {
	re       *regexp.Regexp
	mayMatch func(string) bool
}

func containsLiteral(literal string) func(string) bool {
	return func(s string) bool { return strings.Contains(s, literal) }
}

var secretPatterns = []secretPattern{
	{regexp.MustCompile(`postgres://[^\s"]+`), containsLiteral("postgres://")},
	{regexp.MustCompile(`redis://[^\s"]+`), containsLiteral("redis://")},
	{regexp.MustCompile(`clickhouse://[^\s"]+`), containsLiteral("clickhouse://")},
	{regexp.MustCompile(`https?://[^@\s"]*:[^@\s"]*@[^\s"]+`), containsLiteral("://")},
	{regexp.MustCompile(`Bearer\s+\S+`), containsLiteral("Bearer")},
	{regexp.MustCompile(`strait_[a-zA-Z0-9_]{20,}`), containsLiteral("strait_")},
	{regexp.MustCompile(`(?i)sentry\.io/\S+`), containsSentryHost},
	{regexp.MustCompile(`(?i)\b(token|access_token|refresh_token|api_?key|password|secret|signature|client_secret)=[^&\s"]+`), endsKeywordBeforeEquals},
}

// asciiLowerBit is set in a lower case ASCII letter and clear in its upper case.
const asciiLowerBit = 0x20

// containsSentryHost reports whether s holds ".io/" in any ASCII case, the tail
// of the case-insensitive sentry.io/ pattern. Its characters have no other
// case-fold partners, so no match is missed.
func containsSentryHost(s string) bool {
	for i := range len(s) {
		if s[i] != '/' {
			continue
		}
		if i >= 3 && s[i-3] == '.' && (s[i-2]|asciiLowerBit) == 'i' && (s[i-1]|asciiLowerBit) == 'o' {
			return true
		}
	}
	return false
}

// endsKeywordBeforeEquals reports whether some '=' follows a byte that can end
// one of the credential keywords (token, key, password, secret, signature).
// Those end in n, y, d, t or e, which fold only to their ASCII capitals.
func endsKeywordBeforeEquals(s string) bool {
	for i := 1; i < len(s); i++ {
		if s[i] != '=' {
			continue
		}
		switch s[i-1] {
		case 'n', 'N', 'y', 'Y', 'd', 'D', 't', 'T', 'e', 'E':
			return true
		}
	}
	return false
}

// ScrubSecrets removes connection strings, bearer tokens, API keys from a string.
func ScrubSecrets(s string) string {
	for _, p := range secretPatterns {
		if p.mayMatch(s) {
			s = p.re.ReplaceAllString(s, "[REDACTED]")
		}
	}
	return s
}

// SanitizeQueryString redacts credential-bearing query parameters.
func SanitizeQueryString(qs string) string {
	params, err := url.ParseQuery(qs)
	if err != nil {
		return ""
	}
	for k := range params {
		if isCredentialQueryKey(k) {
			params.Set(k, "[REDACTED]")
		}
	}
	return params.Encode()
}

func shouldDropSentryEvent(event *sentry.Event, hint *sentry.EventHint) bool {
	if err := eventError(event, hint); err != nil && isExpectedError(err, event, hint) {
		return true
	}
	statusClass, ok := event.Tags["status_class"]
	return ok && statusClass != "" && statusClass != "5xx"
}

// isExpectedError reports whether err is part of normal service, which is not reported.
func isExpectedError(err error, event *sentry.Event, hint *sentry.EventHint) bool {
	return isRequestCancellation(err, event, hint) ||
		isValidationOr4xx(err) ||
		isExpectedNotFound(err, event) ||
		errors.Is(err, ErrRetryableResolved) ||
		errors.Is(err, queue.ErrCircuitOpen)
}

func eventError(event *sentry.Event, hint *sentry.EventHint) error {
	if hint != nil && hint.OriginalException != nil {
		return hint.OriginalException
	}
	if event == nil || len(event.Exception) == 0 {
		return nil
	}
	return errors.New(event.Exception[0].Value)
}

func isRequestCancellation(err error, event *sentry.Event, hint *sentry.EventHint) bool {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return (event != nil && event.Request != nil) || (hint != nil && (hint.Request != nil || hint.Context != nil))
}

type statusError interface {
	GetStatus() int
}

func isValidationOr4xx(err error) bool {
	var se statusError
	if errors.As(err, &se) {
		status := se.GetStatus()
		return status >= 400 && status < 500
	}
	return false
}

func isExpectedNotFound(err error, event *sentry.Event) bool {
	if errors.Is(err, ErrExpectedNotFound) {
		return true
	}
	if isKnownNotFound(err) {
		return event != nil && event.Tags["expected_not_found"] == "true"
	}
	return false
}

func isKnownNotFound(err error) bool {
	return errors.Is(err, pgx.ErrNoRows) ||
		errors.Is(err, store.ErrRunNotFound) ||
		errors.Is(err, store.ErrJobNotFound) ||
		errors.Is(err, store.ErrProjectNotFound) ||
		errors.Is(err, store.ErrPipelineNotFound) ||
		errors.Is(err, store.ErrPipelineRunNotFound) ||
		errors.Is(err, store.ErrPipelineStepRunNotFound) ||
		errors.Is(err, store.ErrWorkerNotFound) ||
		errors.Is(err, store.ErrWebhookSubscriptionNotFound)
}

func sanitizeSentryEvent(event *sentry.Event) {
	if event.Request != nil {
		event.Request.Headers = nil
		event.Request.Cookies = ""
		event.Request.Data = ""
		event.Request.Env = nil
		event.Request.URL = scrubSentryURL(event.Request.URL)
		if event.Request.QueryString != "" {
			event.Request.QueryString = SanitizeQueryString(event.Request.QueryString)
		}
	}
	// Only the opaque user id identifies a person in a report; contact and
	// network details and free-form user data stay out.
	event.User = sentry.User{ID: event.User.ID}
	for key, value := range event.Tags {
		event.Tags[key] = SanitizeValue(key, value)
	}
	for i := range event.Exception {
		event.Exception[i].Value = ScrubSecrets(event.Exception[i].Value)
		if st := event.Exception[i].Stacktrace; st != nil {
			// Frame variables hold whatever the failing function held.
			for f := range st.Frames {
				st.Frames[f].Vars = nil
			}
		}
	}
	for _, span := range event.Spans {
		sanitizeSentrySpan(span)
	}
	event.Message = ScrubSecrets(event.Message)
	for i := range event.Breadcrumbs {
		event.Breadcrumbs[i] = sanitizeSentryBreadcrumb(event.Breadcrumbs[i])
	}
	for name, ctx := range event.Contexts {
		event.Contexts[name] = sanitizeSentryContext(ctx, 0)
	}
}

func sanitizeSentrySpan(span *sentry.Span) {
	if span == nil {
		return
	}
	span.Description = scrubSentryURL(span.Description)
	span.Data = sanitizeSentryMap(span.Data, 0)
	for key, value := range span.Data {
		if text, ok := value.(string); ok && strings.HasPrefix(strings.ToLower(key), "db.") {
			span.Data[key] = scrubSQLLiterals(text)
		}
	}
	for key, value := range span.Tags {
		span.Tags[key] = SanitizeValue(key, value)
	}
}

// scrubSentryURL drops credentials and credential-bearing query parameters
// from a URL, and scrubs any other text it holds.
func scrubSentryURL(raw string) string {
	if raw == "" {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ScrubSecrets(raw)
	}
	u.User = nil
	if u.RawQuery != "" {
		u.RawQuery = SanitizeQueryString(u.RawQuery)
	}
	return ScrubSecrets(u.String())
}

func sanitizeSentryContext(ctx sentry.Context, depth int) sentry.Context {
	if len(ctx) == 0 {
		return nil
	}
	out := make(sentry.Context, len(ctx))
	for key, value := range ctx {
		if shouldDropBreadcrumbDataKey(key) {
			continue
		}
		out[key] = sanitizeSentryValue(key, value, depth+1)
	}
	return out
}

func sanitizeSentryMap(values map[string]any, depth int) map[string]any {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]any, len(values))
	for key, value := range values {
		if shouldDropBreadcrumbDataKey(key) {
			continue
		}
		out[key] = sanitizeSentryValue(key, value, depth+1)
	}
	return out
}

func sanitizeSentrySlice(key string, values []any, depth int) []any {
	if len(values) == 0 {
		return nil
	}
	limit := min(len(values), maxSentrySanitizeItems)
	out := make([]any, 0, limit)
	for i := range limit {
		out = append(out, sanitizeSentryValue(key, values[i], depth+1))
	}
	return out
}

func sanitizeSentryValue(key string, value any, depth int) any {
	if depth > maxSentrySanitizeDepth {
		return "[TRUNCATED]"
	}
	switch v := value.(type) {
	case string:
		return SanitizeValue(key, v)
	case map[string]any:
		return sanitizeSentryMap(v, depth+1)
	case []any:
		return sanitizeSentrySlice(key, v, depth+1)
	case []string:
		values := make([]any, 0, len(v))
		for _, item := range v {
			values = append(values, item)
		}
		return sanitizeSentrySlice(key, values, depth+1)
	default:
		return value
	}
}

func shouldDropBreadcrumbDataKey(key string) bool {
	lower := strings.ToLower(key)
	switch lower {
	case "headers", "authorization", "token", "secret", "set-cookie":
		return true
	}
	// Any key that names a body, a payload, or a cookie holds customer data.
	return strings.Contains(lower, "body") || strings.Contains(lower, "payload") || strings.Contains(lower, "cookie")
}

// sqlLiteralPattern matches a quoted SQL string literal.
var sqlLiteralPattern = regexp.MustCompile(`'(?:[^']|'')*'`)

// scrubSQLLiterals replaces quoted literals in a statement with a placeholder,
// so values that were inlined into the text do not travel with a trace.
func scrubSQLLiterals(statement string) string {
	return sqlLiteralPattern.ReplaceAllString(statement, "'?'")
}

func isHeavyTransaction(event *sentry.Event) bool {
	name := event.Transaction
	if name == "" && event.Request != nil {
		name = event.Request.URL
	}
	return isHeavyTransactionName(name)
}

func isHeavyTransactionName(name string) bool {
	name = strings.ToLower(name)
	return strings.Contains(name, "sse") ||
		strings.Contains(name, "stream") ||
		strings.Contains(name, "/logs") ||
		strings.Contains(name, "log stream")
}

func stableModulo(s string, modulo uint32) uint32 {
	if modulo == 0 {
		return 0
	}
	var h uint32 = 2166136261
	for i := range len(s) {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h % modulo
}
