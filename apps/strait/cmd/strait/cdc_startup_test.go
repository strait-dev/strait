package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/health"

	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeCDCLink fails Health for the first healthFailures calls and EnsureConsumer for
// the first ensureFailures calls, then succeeds.
type fakeCDCLink struct {
	healthFailures atomic.Int32
	ensureFailures atomic.Int32
	healthCalls    atomic.Int32
	ensureCalls    atomic.Int32
}

func (f *fakeCDCLink) Health(context.Context) error {
	f.healthCalls.Add(1)
	if f.healthFailures.Add(-1) >= 0 {
		return errors.New("sequin health returned HTTP 500")
	}
	return nil
}

func (f *fakeCDCLink) EnsureConsumer(context.Context, []string) error {
	f.ensureCalls.Add(1)
	if f.ensureFailures.Add(-1) >= 0 {
		return errors.New("sequin consumer not ready")
	}
	return nil
}

func noCDCDelay(int) time.Duration { return time.Millisecond }

func TestConnectCDC(t *testing.T) {
	t.Parallel()

	t.Run("retries past a long Sequin outage and then provisions the consumer", func(t *testing.T) {
		t.Parallel()
		link := &fakeCDCLink{}
		// More failures than the old five-attempt limit that stopped the API from starting.
		link.healthFailures.Store(12)
		link.ensureFailures.Store(2)

		require.NoError(t, connectCDC(context.Background(), link, "strait-cdc", noCDCDelay))

		assert.Equal(t, int32(15), link.healthCalls.Load(), "health is checked again after every failed provision attempt")
		assert.Equal(t, int32(3), link.ensureCalls.Load())
	})

	t.Run("stops when the context ends while Sequin is down", func(t *testing.T) {
		t.Parallel()
		link := &fakeCDCLink{}
		link.healthFailures.Store(1 << 30)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- connectCDC(ctx, link, "strait-cdc", noCDCDelay) }()

		require.Eventually(t, func() bool { return link.healthCalls.Load() >= 3 }, 5*time.Second, time.Millisecond)
		cancel()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("connectCDC did not return after the context was canceled")
		}
	})

	t.Run("backoff grows and is capped at 30 seconds", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, time.Second, cdcConnectDelay(0))
		assert.Equal(t, 2*time.Second, cdcConnectDelay(1))
		assert.Equal(t, 30*time.Second, cdcConnectDelay(5))
		assert.Equal(t, 30*time.Second, cdcConnectDelay(500))
		assert.Equal(t, time.Second, cdcConnectDelay(-3))
	})
}

func TestStartCDCConsumer_DoesNotWaitForSequin(t *testing.T) {
	t.Parallel()

	var healthCalls atomic.Int32
	sequin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		healthCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(sequin.Close)

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	t.Cleanup(func() { _ = rdb.Close() })
	cfg := &config.Config{
		SequinBaseURL:      sequin.URL,
		SequinConsumerName: "strait-cdc",
		SequinAPIToken:     "token",
		SequinDatabaseName: "strait-db",
		CDCBatchSize:       10,
		CDCWaitTimeMs:      10,
		WorkerDrainTimeout: time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	g := pool.New().WithContext(ctx).WithCancelOnError()

	started := time.Now()
	receiver := startCDCConsumer(g, cfg, noopServicePub{}, nil, nil, rdb, nil)
	require.NotNil(t, receiver, "the webhook receiver is returned even when Sequin is down")
	assert.Less(t, time.Since(started), 500*time.Millisecond, "startup must not wait on Sequin")

	require.Eventually(t, func() bool { return healthCalls.Load() >= 1 }, 5*time.Second, 5*time.Millisecond,
		"the connect loop keeps probing Sequin in the background")

	cancel()
	waited := make(chan error, 1)
	go func() { waited <- g.Wait() }()
	select {
	case err := <-waited:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the group did not stop after the context was canceled")
	}
}

func TestSequinDownDegradesReadinessInsteadOfFailingIt(t *testing.T) {
	t.Parallel()

	reg := health.NewRegistry()
	reg.Register(health.NewChecker("database", func(context.Context) error { return nil }))
	reg.Register(health.NewSequinChecker(downSequin{}))

	result := reg.CheckAll(context.Background())

	assert.Equal(t, health.StatusDegraded, result.Status)
	var sequinStatus health.Status
	for _, c := range result.Components {
		if c.Name == "sequin_cdc" {
			sequinStatus = c.Status
		}
	}
	assert.Equal(t, health.StatusDown, sequinStatus, "the component still reports down so operators see it")
}

type downSequin struct{}

func (downSequin) Health(context.Context) error { return errors.New("HTTP 500") }

func (downSequin) SinkConsumerHealth(context.Context) error { return errors.New("HTTP 500") }
