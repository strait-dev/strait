package rest

import (
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"strait/internal/usage"
)

// Usage response headers. They describe the tightest run limit the project has, so a
// client can see how many runs it has left before a 429. A project with no run limit gets
// none of them (REST-114).
const (
	headerUsageMeter     = "X-Strait-Usage-Meter"
	headerUsageLimit     = "X-Strait-Usage-Limit"
	headerUsageRemaining = "X-Strait-Usage-Remaining"
	headerUsageReset     = "X-Strait-Usage-Reset"
)

// usageHeaders adds the usage headers to the response of an authenticated project request.
// A usage read that fails leaves the headers off: the request itself is not affected.
func (s *Server) usageHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.usageReader != nil {
			s.setUsageHeaders(w, r)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) setUsageHeaders(w http.ResponseWriter, r *http.Request) {
	projectID := projectIDFromContext(r.Context())
	if projectID == "" {
		return
	}
	statuses, err := s.usageReader.Status(r.Context(), projectID, usage.MeterRuns)
	if err != nil {
		slog.Warn("usage headers skipped", fieldProjectID, projectID, fieldError, err)
		return
	}
	tight, ok := usage.Tightest(statuses)
	if !ok {
		return
	}
	reset := int64(math.Ceil(time.Until(tight.ResetAt).Seconds()))
	w.Header().Set(headerUsageMeter, string(usage.MeterRuns))
	w.Header().Set(headerUsageLimit, strconv.FormatInt(tight.Limit, 10))
	w.Header().Set(headerUsageRemaining, strconv.FormatInt(tight.Remaining, 10))
	w.Header().Set(headerUsageReset, strconv.FormatInt(max(reset, 0), 10))
}
