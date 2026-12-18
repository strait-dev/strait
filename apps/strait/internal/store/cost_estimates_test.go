package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// silentWarehouse is a ClickHouse that takes a connection and never answers.
type silentWarehouse struct{ asked atomic.Int64 }

func (w *silentWarehouse) Connect(context.Context) (driver.Conn, error) { return silentConn{w}, nil }
func (w *silentWarehouse) Driver() driver.Driver                        { return nil }

type silentConn struct{ *silentWarehouse }

func (silentConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (silentConn) Begin() (driver.Tx, error)           { return nil, errors.New("not used") }
func (silentConn) Close() error                        { return nil }

func (c silentConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.asked.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestGetJobCostEstimateDoesNotWaitForClickHouse_INS092(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		warehouse := &silentWarehouse{}
		db := sql.OpenDB(warehouse)
		defer func() { assert.NoError(t, db.Close()) }()
		q := New(nil)
		q.SetClickHouseDB(db)
		estimate := func(ctx context.Context) time.Duration {
			start := time.Now()
			est, err := q.withDB(nil).GetJobCostEstimate(ctx, "job")
			require.NoError(t, err)
			assert.Equal(t, flatRateCostMicrousd, est.AvgCostMicrousd)
			assert.Zero(t, est.SampleCount)
			return time.Since(start)
		}

		gone, cancel := context.WithCancel(t.Context())
		cancel()
		estimate(gone)

		assert.Equal(t, costHistoryTimeout, estimate(t.Context()), "a caller that went away says nothing about the server")
		asked := warehouse.asked.Load()
		assert.Zero(t, estimate(t.Context()), "the runs after a failure do not wait")
		assert.Equal(t, asked, warehouse.asked.Load())

		time.Sleep(costHistoryPause)
		assert.Equal(t, costHistoryTimeout, estimate(t.Context()), "it asks again after the pause")
		assert.Greater(t, warehouse.asked.Load(), asked)
	})
}
