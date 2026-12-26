package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// panicOnceConnector panics on its first statement and takes every later one.
type panicOnceConnector struct{ statements *atomic.Int64 }

func (c panicOnceConnector) Connect(context.Context) (driver.Conn, error) {
	return panicOnceConn{statements: c.statements}, nil
}
func (panicOnceConnector) Driver() driver.Driver { return stalledDriver{} }

type panicOnceConn struct {
	stalledConn

	statements *atomic.Int64
}

func (c panicOnceConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	if c.statements.Add(1) == 1 {
		panic("driver bug")
	}
	return driver.ResultNoRows, nil
}

func newLoopExporter(t *testing.T, connector driver.Connector) *Exporter {
	t.Helper()
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	e := NewExporter(&Client{db: db, logger: slog.New(slog.DiscardHandler)}, ExporterConfig{
		Enabled: true, BatchSize: 10, FlushInterval: time.Second,
	}, slog.New(slog.DiscardHandler))
	require.NotNil(t, e)
	return e
}

func TestDUR395_AClickHouseFlushThatPanicsEndsNotTheLoop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		statements := &atomic.Int64{}
		e := newLoopExporter(t, panicOnceConnector{statements: statements})
		e.Start(t.Context())
		e.Start(t.Context()) // starts no second loop

		require.True(t, e.Enqueue(RunEventRecord{EventID: "lost"}))
		time.Sleep(1500 * time.Millisecond)
		require.Equal(t, int64(1), statements.Load())
		require.True(t, e.Enqueue(RunEventRecord{EventID: "next"}))
		time.Sleep(time.Second)
		assert.Equal(t, int64(2), statements.Load(), "the flush after the one that panicked runs")

		require.True(t, e.Enqueue(RunEventRecord{EventID: "last"}))
		e.Stop()
		assert.Equal(t, int64(3), statements.Load(), "Stop flushes what is left")
		e.Stop()
		assert.Zero(t, e.PendingCount())
	})
}

func TestDUR303_AnExporterStartedDuringTheShutdownFlushesOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		statements := &atomic.Int64{}
		statements.Add(1) // no panic
		e := newLoopExporter(t, panicOnceConnector{statements: statements})
		require.True(t, e.Enqueue(RunEventRecord{EventID: "early"}))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		e.Start(ctx)
		e.Stop()
		assert.Equal(t, int64(2), statements.Load())
	})
}

func TestDUR303_StopOfAnExporterThatNeverStarted(t *testing.T) {
	t.Parallel()
	e := newLoopExporter(t, stalledConnector{})
	e.Stop()
	e.Stop()
	assert.False(t, e.Enqueue(RunEventRecord{EventID: "late"}))
}
