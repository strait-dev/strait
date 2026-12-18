//go:build !integration

package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// judgingConnector fails every connection with a code that, in the answer to an
// insert, would be about its rows.
type judgingConnector struct{ connects chan struct{} }

func (c judgingConnector) Connect(context.Context) (driver.Conn, error) {
	c.connects <- struct{}{}
	return nil, &clickhouse.Exception{Code: 53, Message: "type mismatch"}
}

func (judgingConnector) Driver() driver.Driver { return stalledDriver{} }

func pendingClient(t *testing.T, connector driver.Connector) *Client {
	t.Helper()
	client, err := New(Config{Enabled: true, URL: "clickhouse://localhost:0"}, nil)
	require.NoError(t, err)
	require.NoError(t, client.Close())
	client.db = sql.OpenDB(connector)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	return client
}

func TestInsertWaitsForTheSchema(t *testing.T) {
	t.Parallel()

	t.Run("EVT-069 EVT-224 a schema that cannot be made judges no row, and is tried again", func(t *testing.T) {
		t.Parallel()
		connector := judgingConnector{connects: make(chan struct{}, 10)}
		exporter := NewExporter(pendingClient(t, connector), ExporterConfig{Enabled: true}, nil)
		batch := Batch{Token: "token", InsertedAt: time.Now()}

		for attempt := 1; attempt <= 2; attempt++ {
			err := exporter.Insert(t.Context(), batch, []any{RunEventRecord{EventID: "event"}})
			require.ErrorContains(t, err, "create the clickhouse schema")
			require.NotErrorIs(t, err, ErrRefused, "the rows would be set aside and never sent")
			assert.Len(t, connector.connects, attempt)
		}
	})

	t.Run("EVT-224 buffered rows are kept for the next flush", func(t *testing.T) {
		t.Parallel()
		exporter := NewExporter(pendingClient(t, judgingConnector{connects: make(chan struct{}, 10)}), ExporterConfig{Enabled: true}, nil)
		require.True(t, exporter.Enqueue(JobMetadataRecord{JobID: "job"}))
		exporter.flush(t.Context())
		assert.Equal(t, 1, exporter.PendingCount())
	})

	t.Run("EVT-225 an insert does not wait past its deadline for another that makes the schema", func(t *testing.T) {
		t.Parallel()
		connector := judgingConnector{connects: make(chan struct{}, 10)}
		client := pendingClient(t, connector)
		client.schemaLock <- struct{}{}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, client.EnsureSchema(ctx), context.DeadlineExceeded)
		assert.Empty(t, connector.connects)
	})
}
