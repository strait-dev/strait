package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadErrorNamesWhyThereIsNoAnswer(t *testing.T) {
	t.Parallel()
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	for name, tc := range map[string]struct {
		err  error
		want error
	}{
		"INS-092 a refused connection is unavailable":    {refused, ErrUnavailable},
		"INS-092 a connection that ended is unavailable": {io.EOF, ErrUnavailable},
		"INS-092 a server at its limit is unavailable":   {&clickhouse.Exception{Code: 202}, ErrUnavailable},
		"INS-025 a passed deadline is a timeout":         {context.DeadlineExceeded, ErrQueryTimeout},
		"INS-025 a query the server stopped is a timeout": {
			&clickhouse.Exception{Code: 159}, ErrQueryTimeout,
		},
		"INS-025 a pool with no free connection is a timeout": {clickhouse.ErrAcquireConnTimeout, ErrQueryTimeout},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := readError(fmt.Errorf("read: %w", tc.err))
			require.ErrorIs(t, got, tc.want)
			require.ErrorIs(t, got, tc.err, "the cause stays for the log")
			assert.Equal(t, got, readError(got), "an error is typed once")
		})
	}

	t.Run("INS-025 a caller that left and a query the server refuses keep their own error", func(t *testing.T) {
		t.Parallel()
		for _, err := range []error{context.Canceled, &clickhouse.Exception{Code: 62}, errors.New("scan")} {
			got := readError(err)
			require.NotErrorIs(t, got, ErrUnavailable)
			require.NotErrorIs(t, got, ErrQueryTimeout)
		}
		assert.NoError(t, readError(nil))
	})

	t.Run("INS-024 a store without a client is unavailable", func(t *testing.T) {
		t.Parallel()
		_, err := NewAnalyticsStore(nil, nil).GetRunSummary(t.Context(), "project", time.Now().Add(-time.Hour), time.Now())
		assert.ErrorIs(t, err, ErrUnavailable)
	})
}

func TestWholeDays(t *testing.T) {
	t.Parallel()
	at := func(day, hour int) time.Time { return time.Date(2026, 6, day, hour, 0, 0, 0, time.UTC) }
	for name, tc := range map[string]struct{ from, to, first, end time.Time }{
		"INS-089 a window of whole days has no edges":         {at(1, 0), at(3, 0), at(1, 0), at(3, 0)},
		"INS-089 the parts of days at the edges are left out": {at(1, 5), at(4, 7), at(2, 0), at(4, 0)},
		"INS-089 a window over one midnight has no whole day": {at(1, 5), at(2, 7), at(2, 0), at(2, 0)},
		"INS-089 a window within a day has no whole day":      {at(1, 5), at(1, 7), at(2, 0), at(2, 0)},
		"INS-089 days are UTC whatever the zone of the caller": {
			at(1, 0).In(time.FixedZone("x", 3*3600)), at(3, 0), at(1, 0), at(3, 0),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			first, end := wholeDays(tc.from, tc.to)
			assert.Equal(t, tc.first, first)
			assert.Equal(t, tc.end, end)
		})
	}
}

func TestWithMilliseconds(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 6, 7, 12, 0, 0, 7_900_000, time.UTC)
	early := time.Unix(5, 0)
	var none *time.Time
	assert.Equal(t, []any{"a", fmt.Sprintf("%d.007", at.Unix()), fmt.Sprintf("%d.007", at.Unix()), nil, early, 3},
		withMilliseconds([]any{"a", at, &at, none, early, 3}))
}
