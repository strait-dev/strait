//go:build integration || crash

package testutil

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	testClickHouseImage = "clickhouse/clickhouse-server:25.8-alpine"
	// TestClickHouseDatabase is the database a TestClickHouse is created with.
	TestClickHouseDatabase = "strait"
)

// TestClickHouse is a ClickHouse server of its own, for tests of what reaches
// the analytics store.
type TestClickHouse struct {
	// URL is the native protocol URL, with credentials and without a database.
	URL       string
	container testcontainers.Container
}

// SetupTestClickHouse starts a server. The caller terminates it.
func SetupTestClickHouse(ctx context.Context) (*TestClickHouse, error) {
	defer testTiming("SetupTestClickHouse")()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        testClickHouseImage,
			ExposedPorts: []string{"8123/tcp", "9000/tcp"},
			Env: map[string]string{
				"CLICKHOUSE_DB":       TestClickHouseDatabase,
				"CLICKHOUSE_USER":     "strait",
				"CLICKHOUSE_PASSWORD": "strait",
			},
			WaitingFor: wait.ForAll(
				wait.ForHTTP("/ping").WithPort("8123/tcp"),
				wait.ForListeningPort("9000/tcp").SkipInternalCheck(),
			).WithDeadline(2 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		return nil, fmt.Errorf("start clickhouse container: %w", err)
	}
	ch := &TestClickHouse{container: container}
	host, err := container.Host(ctx)
	if err != nil {
		return nil, fmt.Errorf("clickhouse host: %w", ch.abandon(ctx, err))
	}
	port, err := container.MappedPort(ctx, "9000/tcp")
	if err != nil {
		return nil, fmt.Errorf("clickhouse port: %w", ch.abandon(ctx, err))
	}
	ch.URL = "clickhouse://strait:strait@" + net.JoinHostPort(host, port.Port())
	return ch, nil
}

func (ch *TestClickHouse) abandon(ctx context.Context, cause error) error {
	if err := ch.Terminate(ctx); err != nil {
		return fmt.Errorf("%w (and %w)", cause, err)
	}
	return cause
}

// Terminate stops the server.
func (ch *TestClickHouse) Terminate(ctx context.Context) error {
	if err := ch.container.Terminate(ctx); err != nil {
		return fmt.Errorf("terminate clickhouse container: %w", err)
	}
	return nil
}
