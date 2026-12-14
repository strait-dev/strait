package api

import (
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

const unmatchedRoute = "unmatched"

// requestMetricOption labels a request with the HTTP method, the matched chi
// route pattern, and the response status. The route pattern keeps ids out of
// the label, so the series count stays bounded by the route table.
func requestMetricOption(r *http.Request, status int) otelmetric.MeasurementOption {
	route := chiRoutePattern(r)
	if route == "" {
		route = unmatchedRoute
	}
	attrs := []attribute.KeyValue{
		attribute.String(fieldMethod, r.Method),
		attribute.String("route", route),
		attribute.Int(fieldStatus, status),
	}
	return otelmetric.WithAttributes(attrs...)
}
