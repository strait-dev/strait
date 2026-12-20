package rest

import (
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

const (
	unmatchedRoute = "unmatched"
	otherMethod    = "OTHER"
)

// requestMetricOption labels a request with the HTTP method, the matched chi
// route pattern, and the response status. The route pattern keeps ids out of
// the label, and unknown methods share one label, so the series count stays
// bounded by the route table and the standard methods.
func requestMetricOption(r *http.Request, status int) otelmetric.MeasurementOption {
	route := chiRoutePattern(r)
	if route == "" {
		route = unmatchedRoute
	}
	attrs := []attribute.KeyValue{
		attribute.String(fieldMethod, normalizeRequestMethod(r.Method)),
		attribute.String("route", route),
		attribute.Int(fieldStatus, status),
	}
	return otelmetric.WithAttributes(attrs...)
}

func normalizeRequestMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method
	default:
		return otherMethod
	}
}
