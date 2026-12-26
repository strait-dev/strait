package telemetry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A test binary cannot build the production exporters: an OTLP endpoint left in the environment
// would receive what the tests report.
func TestOBS042_TestBinaryRefusesARemoteExporter(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{
		"https://otel.example.com",
		"http://10.0.0.4:4318",
		"http://localhost.example.com:4318",
		"https://user:secret@collector:4318/v1/traces",
	} {
		_, err := Init(context.Background(), "strait", endpoint, "test")
		require.ErrorIs(t, err, ErrExportFromTest, endpoint)
		_, _, err = InitLogBridge(context.Background(), "strait", endpoint, "test")
		require.ErrorIs(t, err, ErrExportFromTest, endpoint)
	}
}
