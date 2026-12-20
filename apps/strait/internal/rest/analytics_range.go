package rest

import (
	"context"
	"fmt"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// rangeRead is one analytics query of a project over a time range.
type rangeRead[T any] func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time) (T, error)

// rangeQuery checks what an analytics endpoint takes besides the time range, and
// returns the query to run with the attributes that describe it.
type rangeQuery[T any] func(ctx context.Context) (rangeRead[T], []attribute.KeyValue, error)

// rangeAnalytics answers one analytics endpoint over a time range, in a span
// named after it. what names the result in the error of a failed read.
func rangeAnalytics[T any](
	ctx context.Context,
	s *Server,
	name, what, fromParam, toParam string,
	query rangeQuery[T],
) (T, error) {
	var zero T
	ctx, span := otel.Tracer("strait").Start(ctx, "api."+name)
	defer span.End()

	from, to, err := parseCostTimeRangeTyped(fromParam, toParam)
	if err != nil {
		return zero, err
	}
	read, attrs, err := query(ctx)
	if err != nil {
		return zero, err
	}
	span.SetAttributes(attribute.String(fieldFrom, from.Format(time.RFC3339)), attribute.String("to", to.Format(time.RFC3339)))
	span.SetAttributes(attrs...)

	backend, err := s.requireAnalytics()
	if err != nil {
		return zero, err
	}
	result, err := read(backend, ctx, projectIDFromContext(ctx), from, to)
	if err != nil {
		return zero, internalError("failed to get "+what, err)
	}
	return result, nil
}

// overRange is a query that takes the time range alone.
func overRange[T any](read rangeRead[T]) rangeQuery[T] {
	return func(context.Context) (rangeRead[T], []attribute.KeyValue, error) {
		return read, nil, nil
	}
}

// byBucket is a query that takes the time range in hour or day buckets.
func byBucket[T any](
	bucketParam string,
	read func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time, bucket string) (T, error),
) rangeQuery[T] {
	return func(context.Context) (rangeRead[T], []attribute.KeyValue, error) {
		bucket, err := normalizeAnalyticsBucket(bucketParam)
		if err != nil {
			return nil, nil, err
		}
		bound := func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time) (T, error) {
			return read(a, ctx, projectID, from, to, bucket)
		}
		return bound, []attribute.KeyValue{attribute.String("bucket", bucket)}, nil
	}
}

// topN is a query that takes the time range and how many rows to answer.
func topN[T any](
	limit func(context.Context) (int, error),
	read func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time, limit int) (T, error),
) rangeQuery[T] {
	return func(ctx context.Context) (rangeRead[T], []attribute.KeyValue, error) {
		n, err := limit(ctx)
		if err != nil {
			return nil, nil, err
		}
		bound := func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time) (T, error) {
			return read(a, ctx, projectID, from, to, n)
		}
		return bound, []attribute.KeyValue{attribute.Int("limit", n)}, nil
	}
}

// zeroIsDefault reads a limit parameter where zero asks for the default.
func zeroIsDefault(limit, fallback, most int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) {
		if limit == 0 {
			limit = fallback
		}
		if limit < 1 || limit > most {
			return 0, limitRangeError(most)
		}
		return limit, nil
	}
}

// zeroIsRefused reads a limit parameter where only an absent one asks for the
// default: a limit given as zero is out of range.
func zeroIsRefused(limit, fallback, most int) func(context.Context) (int, error) {
	return func(ctx context.Context) (int, error) {
		if r := requestFromContext(ctx); limit == 0 && r != nil && r.URL.Query().Has("limit") {
			return 0, limitRangeError(most)
		}
		return zeroIsDefault(limit, fallback, most)(ctx)
	}
}

func limitRangeError(most int) error {
	return huma.Error400BadRequest(fmt.Sprintf("limit must be between 1 and %d", most))
}
