package api

import (
	"sync"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

const (
	minStatusMetricOption = 100
	maxStatusMetricOption = 599
)

// statusMetricOptions holds the attribute option of every HTTP status a
// response can carry, built once on first use. The request metric records one
// per request, and WithAttributes builds and sorts an attribute set on each
// call.
var statusMetricOptions = sync.OnceValue(func() []otelmetric.MeasurementOption {
	options := make([]otelmetric.MeasurementOption, maxStatusMetricOption-minStatusMetricOption+1)
	for status := minStatusMetricOption; status <= maxStatusMetricOption; status++ {
		options[status-minStatusMetricOption] = otelmetric.WithAttributes(attribute.Int(fieldStatus, status))
	}
	return options
})

// statusMetricOption returns the attribute option for a response status. A
// status outside 100 to 599 is built on the spot.
func statusMetricOption(status int) otelmetric.MeasurementOption {
	if status < minStatusMetricOption || status > maxStatusMetricOption {
		return otelmetric.WithAttributes(attribute.Int(fieldStatus, status))
	}
	return statusMetricOptions()[status-minStatusMetricOption]
}
