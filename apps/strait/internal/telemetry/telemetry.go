package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

const (
	schemeHTTP = "http"
)

// Init sets up OpenTelemetry tracing with an OTLP HTTP exporter.
// Returns a shutdown function that should be deferred.
// If endpoint is empty, no span is recorded and the trace context of a caller is still passed on.
func Init(ctx context.Context, serviceName, endpoint, environment string) (func(context.Context) error, error) {
	return InitWithOptions(ctx, serviceName, endpoint, environment, TraceOptions{SampleRate: 1})
}

// TraceOptions tunes trace export.
type TraceOptions struct {
	// SampleRate is the fraction of traces exported, chosen by trace id.
	// Error spans are exported whatever the rate. See NewTraceSampler.
	SampleRate float64
	// QueueSize bounds the export queue; zero means DefaultSpanQueueSize.
	QueueSize int
}

// InitWithOptions is Init with a sampling rate and a queue bound.
func InitWithOptions(ctx context.Context, serviceName, endpoint, environment string, opts TraceOptions) (func(context.Context) error, error) {
	// Set without an exporter too: the trace of a caller goes through this server to the code it calls,
	// whether or not this server reports spans of its own.
	otel.SetTextMapPropagator(propagation.TraceContext{})

	if endpoint == "" {
		slog.Info("otel tracing disabled (no endpoint configured)")
		return func(context.Context) error { return nil }, nil
	}

	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, otlpEndpointParseError("trace", err)
	}
	if err := refuseExportFromTest(u); err != nil {
		return nil, err
	}
	exporterOpts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(u.Host),
	}
	if u.Scheme == schemeHTTP {
		exporterOpts = append(exporterOpts, otlptracehttp.WithInsecure())
	}
	exporter, err := otlptracehttp.New(ctx, exporterOpts...)
	if err != nil {
		return nil, fmt.Errorf("create otlp exporter: %w", err)
	}

	attrs := []attribute.KeyValue{
		semconv.ServiceName(serviceName),
	}
	if environment != "" {
		attrs = append(attrs, semconv.DeploymentEnvironmentNameKey.String(environment))
	}

	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			attrs...,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("create resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(NewTraceSampler(opts.SampleRate)),
		sdktrace.WithIDGenerator(NewSpanIDGenerator()),
		sdktrace.WithSpanProcessor(NewBoundedSpanProcessor(scrubbingExporter{exporter}, opts.QueueSize, otel.Meter("strait/telemetry"), slog.Default())),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)

	slog.Info("otel tracing enabled", "endpoint", redactOTLPEndpoint(u))

	return tp.Shutdown, nil
}

// ErrExportFromTest is the refusal to build an exporter in a test binary.
var ErrExportFromTest = errors.New("a test exports telemetry only to this machine; record it with internal/testutil/telemetrytest")

// refuseExportFromTest keeps the telemetry of a test on the machine: an endpoint from the
// environment of the developer or of CI must not receive it.
func refuseExportFromTest(u *url.URL) error {
	if !testing.Testing() {
		return nil
	}
	host := u.Hostname()
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return ErrExportFromTest
}

// otlpEndpointParseError reports an unusable OTLP endpoint without repeating
// the endpoint: a url.Error carries the whole raw URL, which can include
// credentials in its userinfo or query.
func otlpEndpointParseError(kind string, err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return fmt.Errorf("parse otel %s endpoint: %w", kind, urlErr.Err)
	}
	return fmt.Errorf("parse otel %s endpoint: %w", kind, err)
}

func redactOTLPEndpoint(u *url.URL) string {
	if u == nil {
		return ""
	}
	redacted := *u
	if redacted.User != nil {
		redacted.User = nil
	}

	query := redacted.Query()
	for key := range query {
		if isCredentialQueryKey(key) {
			query.Set(key, "[redacted]")
		}
	}
	redacted.RawQuery = query.Encode()
	return redacted.String()
}

//nolint:cyclop,gocyclo // one list of credential parameter names
func isCredentialQueryKey(key string) bool {
	key = strings.ToLower(key)
	switch key {
	case "code",
		"jwt",
		"oauth_verifier",
		"passcode",
		"samlart",
		"samlresponse",
		"session",
		"sessionid",
		"sid",
		"sig",
		"ticket":
		return true
	}
	return strings.Contains(key, "token") ||
		strings.Contains(key, "key") ||
		strings.Contains(key, "secret") ||
		strings.Contains(key, "password") ||
		strings.Contains(key, "auth") ||
		strings.Contains(key, "credential") ||
		strings.Contains(key, "signature") ||
		strings.Contains(key, "session") ||
		strings.Contains(key, "jwt") ||
		strings.Contains(key, "saml") ||
		strings.Contains(key, "assertion") ||
		strings.Contains(key, "ticket")
}
