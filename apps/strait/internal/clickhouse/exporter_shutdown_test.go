package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stalledConnector opens connections whose statements block until their context
// ends: a ClickHouse server that accepted the connection and stopped answering.
type stalledConnector struct{}

func (stalledConnector) Connect(context.Context) (driver.Conn, error) { return stalledConn{}, nil }
func (stalledConnector) Driver() driver.Driver                        { return stalledDriver{} }

type stalledDriver struct{}

func (stalledDriver) Open(string) (driver.Conn, error) { return stalledConn{}, nil }

type stalledConn struct{}

func (stalledConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (stalledConn) Close() error                        { return nil }
func (stalledConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (stalledConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// DUR-303: ClickHouse is never required for correctness, so a server that stops
// answering must not hold the process open at shutdown.
func TestDUR303_StalledClickHouseDoesNotHoldStop(t *testing.T) {
	t.Parallel()

	t.Run("DUR-303 Stop returns within the final flush timeout", func(t *testing.T) {
		t.Parallel()
		db := sql.OpenDB(stalledConnector{})
		t.Cleanup(func() { _ = db.Close() })
		e := NewExporter(&Client{db: db, logger: slog.Default()}, ExporterConfig{
			Enabled: true, BatchSize: 10, FlushInterval: time.Hour,
		}, slog.Default())
		require.NotNil(t, e)
		e.flushTimeout = 50 * time.Millisecond
		e.finalFlushTimeout = 50 * time.Millisecond
		e.Start(context.Background())
		require.True(t, e.Enqueue(RunEventRecord{EventID: "e1", RunID: "r1"}))

		stopped := make(chan struct{})
		go func() {
			e.Stop()
			close(stopped)
		}()

		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop is still waiting on a ClickHouse insert that never answers")
		}
	})

	t.Run("DUR-303 a flush that times out keeps the batch for the retry", func(t *testing.T) {
		t.Parallel()
		db := sql.OpenDB(stalledConnector{})
		t.Cleanup(func() { _ = db.Close() })
		e := NewExporter(&Client{db: db, logger: slog.Default()}, ExporterConfig{
			Enabled: true, BatchSize: 10, FlushInterval: time.Hour,
		}, slog.Default())
		require.NotNil(t, e)
		e.flushTimeout = 20 * time.Millisecond
		require.True(t, e.Enqueue(RunEventRecord{EventID: "e1", RunID: "r1"}))

		start := time.Now()
		e.flush(context.Background())

		assert.Less(t, time.Since(start), 2*time.Second)
		assert.Equal(t, 1, e.PendingLen(), "the batch is requeued, not lost, after one failure")
	})
}
