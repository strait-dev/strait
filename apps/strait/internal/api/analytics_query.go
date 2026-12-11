package api

import (
	"context"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// analyticsRead names one analytics read over a time range: its span, the range
// as the caller wrote it, and what a failed read is called.
type analyticsRead struct {
	span, from, to, failure string
}

// pageBound is the default and the largest limit of a ranked read.
type pageBound struct {
	fallback, largest int
	// refuseZero refuses a limit the caller wrote as 0 instead of reading it
	// as not given.
	refuseZero bool
}

func (b pageBound) limit(ctx context.Context, given int) (int, error) {
	refusal := huma.Error400BadRequest("limit must be between 1 and " + strconv.Itoa(b.largest))
	if given == 0 {
		if r := requestFromContext(ctx); b.refuseZero && r != nil && r.URL.Query().Has("limit") {
			return 0, refusal
		}
		given = b.fallback
	}
	if given < 1 || given > b.largest {
		return 0, refusal
	}
	return given, nil
}

var (
	shortRanking = pageBound{fallback: 10, largest: 100, refuseZero: true}
	longRanking  = pageBound{fallback: 50, largest: 500, refuseZero: true}
	// The job rankings take a limit of 0 as not given.
	jobRanking = pageBound{fallback: 10, largest: 100}
)

// readBucketedAnalytics reads the caller project's series in time buckets.
func readBucketedAnalytics[T any](
	ctx context.Context,
	s *Server,
	q analyticsRead,
	bucketName string,
	read func(AnalyticsStore, context.Context, string, time.Time, time.Time, string) (T, error),
) (result T, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, q.span)
	defer span.End()
	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(q.from, q.to)
	if err != nil {
		return result, err
	}
	bucket, err := normalizeAnalyticsBucket(bucketName)
	if err != nil {
		return result, err
	}
	span.SetAttributes(attribute.String("from", from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)), attribute.String("bucket", bucket))
	result, rErr := read(s.analytics(), ctx, projectID, from, to, bucket)
	if rErr != nil {
		return result, internalError(q.failure, rErr)
	}
	return result, nil
}

// readRankedAnalytics reads the caller project's first rows of a ranking.
func readRankedAnalytics[T any](
	ctx context.Context,
	s *Server,
	q analyticsRead,
	bound pageBound,
	given int,
	read func(AnalyticsStore, context.Context, string, time.Time, time.Time, int) (T, error),
) (result T, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, q.span)
	defer span.End()
	projectID := projectIDFromContext(ctx)
	from, to, err := parseCostTimeRangeTyped(q.from, q.to)
	if err != nil {
		return result, err
	}
	limit, err := bound.limit(ctx, given)
	if err != nil {
		return result, err
	}
	span.SetAttributes(attribute.String("from", from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)), attribute.Int("limit", limit))
	result, rErr := read(s.analytics(), ctx, projectID, from, to, limit)
	if rErr != nil {
		return result, internalError(q.failure, rErr)
	}
	return result, nil
}
