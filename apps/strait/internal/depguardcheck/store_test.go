package depguardcheck

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOnlyStoreImportsTheDriver(t *testing.T) {
	t.Parallel()

	const (
		pgx     = "github.com/jackc/pgx/v5"
		pgxpool = "github.com/jackc/pgx/v5/pgxpool"
	)
	flagged := map[string]string{
		"internal/runs/a.go":     goSource("internal/runs/a.go", pgx),
		"internal/events/a.go":   goSource("internal/events/a.go", pgxpool),
		"internal/dispatch/a.go": goSource("internal/dispatch/a.go", pgx, pgxpool),
		"internal/health/a.go":   goSource("internal/health/a.go", pgxpool),
	}

	t.Run("TOOL-030 a module that imports pgx or pgxpool is flagged", func(t *testing.T) {
		t.Parallel()

		findings := checkTree(t, flagged)
		requireFinding(t, findings, "internal/runs/a.go", "runs", driverMessage)
		requireFinding(t, findings, "internal/events/a.go", "events", driverMessage)
		requireFinding(t, findings, "internal/dispatch/a.go", "dispatch", driverMessage)
		requireFinding(t, findings, "internal/health/a.go", "health", driverMessage)
	})

	t.Run("TOOL-030 golangci-lint flags the same imports", func(t *testing.T) {
		t.Parallel()

		out, clean := lint(t, writeTree(t, flagged), "depguard")
		require.False(t, clean, out)
		requireLintFinding(t, out, "internal/runs/a.go", "runs", driverMessage)
		requireLintFinding(t, out, "internal/dispatch/a.go", "dispatch", pgxpool, driverMessage)
	})

	t.Run("TOOL-030 store code imports the driver", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{
			"internal/store/a.go":         goSource("internal/store/a.go", pgx, pgxpool),
			"internal/store/pgstore/a.go": goSource("internal/store/pgstore/a.go", pgxpool),
		}
		assert.Empty(t, checkTree(t, files))
		out, clean := lint(t, writeTree(t, files), "depguard")
		assert.True(t, clean, out)
	})

	t.Run("TOOL-030 the other importers of today are each on the allow-list", func(t *testing.T) {
		t.Parallel()

		var driverEdges []string
		for _, e := range realAllowList(t) {
			if strings.HasPrefix(e.Import, pgxPrefix) {
				driverEdges = append(driverEdges, e.Dir)
				assert.NotEqual(t, "internal/store", e.Dir)
			}
		}
		assert.NotEmpty(t, driverEdges)
	})

	t.Run("TOOL-030 an allow-listed package gets only the driver package it lists", func(t *testing.T) {
		t.Parallel()

		file := "internal/worker/a.go"
		edge := Edge{Dir: "internal/worker", Import: pgx + "/pgconn", Phase: "P3", Owner: "runs"}
		findings := checkTree(t, map[string]string{file: goSource(file, pgx+"/pgconn", pgxpool)}, edge)
		requireFinding(t, findings, file, "worker", pgxpool)
		assert.Len(t, findings, 1)
	})
}
