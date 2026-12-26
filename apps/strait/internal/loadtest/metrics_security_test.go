//go:build loadtest

package loadtest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMetricsCollectorRecordsWriteErrors(t *testing.T) {
	t.Parallel()

	mc, err := NewMetricsCollector(MetricsCollectorConfig{
		OutputDir: t.TempDir(),
		Interval:  time.Hour,
	})
	require.NoError(t,

		err)

	mc.filePrefix = "metrics-test"
	require.NoError(t,

		mc.openNewFile())
	require.NoError(t,

		mc.file.Close())

	mc.maxFileSize = 1

	mc.collect(context.Background())

	err = mc.collectionError()
	require.Error(t, err)
	require.Contains(t, err.Error(), "rotating metrics file")
}
