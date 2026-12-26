package rest

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// operationsGolden is what runs before the handler of every operation, in order. STRAIT_UPDATE_GOLDEN=1 writes it
// again: read the difference, because it is a change of who may do what.
const operationsGolden = "testdata/operations.txt"

func mountedTable(t *testing.T) *Table {
	t.Helper()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	table := srv.operations()
	table.mount(idCheckedRouter{Router: chi.NewRouter(), check: srv.requireUUIDPath}, time.Minute)
	return table
}

// The order of the middleware of a route, its plane and its permission change only with the file that lists them.
func TestREST577_ChainOfEveryOperation(t *testing.T) {
	t.Parallel()
	table := mountedTable(t)
	lines := make([]string, 0, len(table.ops))
	for _, op := range table.ops {
		require.NotEmpty(t, op.chain, "%s is not mounted", op.name())
		lines = append(lines, fmt.Sprintf("%s %s\n\t%s\n\t%s\n", op.method, op.path, op.plane, strings.Join(op.chain, "\n\t")))
	}
	slices.Sort(lines)
	got := strings.Join(lines, "\n")
	if os.Getenv("STRAIT_UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(operationsGolden, []byte(got), 0o600))
	}
	want, err := os.ReadFile(operationsGolden)
	require.NoError(t, err)
	assert.Empty(t, cmp.Diff(strings.Split(string(want), "\n"), strings.Split(got, "\n")))
}
