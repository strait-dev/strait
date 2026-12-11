package logdrain

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"strait/internal/domain"
)

func TestWithEventsCounter(t *testing.T) {
	t.Parallel()

	mp := noop.NewMeterProvider()
	meter := mp.Meter("test")
	counter, err := meter.Int64Counter("test_counter")
	require.NoError(t,
		err)

	svc := newTestService()
	w := NewWorker(nil, svc, time.Hour)
	require.Nil(t,
		w.eventsCounter,
	)

	got := w.WithEventsCounter(counter)
	require.Equal(t, w,
		got)
	require.NotNil(t,
		w.eventsCounter,
	)
}

//nolint:paralleltest,tparallel // changes the package variable jsonMarshal
func TestDrainRunEvents_MarshalError(t *testing.T) {
	// Not parallel: modifies package-level jsonMarshal.
	orig := jsonMarshal
	t.Cleanup(func() { jsonMarshal = orig })

	jsonMarshal = func(v any) ([]byte, error) {
		return nil, errors.New("injected marshal failure")
	}

	drain := &domain.LogDrain{
		EndpointURL: "http://example.com",
		AuthType:    "",
	}

	svc := newTestService()
	err := svc.DrainRunEvents(context.Background(), drain, []domain.RunEvent{
		{ID: "evt-1", RunID: "run-1", Message: "test"},
	})
	require.Error(t, err)

	assert.Equal(t, "marshal events: injected marshal failure", err.Error())
}

func TestDrainRunEvents_BearerAuthWithoutToken(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Empty(t, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	drain := &domain.LogDrain{
		EndpointURL: srv.URL,
		AuthType:    "bearer",
		AuthConfig:  map[string]string{}, // no "token" key
	}

	svc := newTestService()
	err := svc.DrainRunEvents(context.Background(), drain, []domain.RunEvent{
		{ID: "evt-1", RunID: "run-1", Message: "test"},
	})
	require.NoError(t,
		err)
}

func TestDrainRunEvents_InvalidURL(t *testing.T) {
	t.Parallel()

	drain := &domain.LogDrain{
		EndpointURL: "://invalid-url",
		AuthType:    "",
	}

	svc := newTestService()
	err := svc.DrainRunEvents(context.Background(), drain, []domain.RunEvent{
		{ID: "evt-1", RunID: "run-1", Message: "test"},
	})
	require.Error(t, err)
}
