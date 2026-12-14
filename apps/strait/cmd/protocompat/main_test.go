package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

const (
	docsDir     = "../../../docs/reference"
	fixturesDir = "../../testdata/protocol"
)

func TestCommittedPagesAreCurrent(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-013 the tables in the docs equal the release list and the constants", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, run(io.Discard, docsDir, fixturesDir, true))
	})

	t.Run("WRK-157 the protocol reference lists every error code", func(t *testing.T) {
		t.Parallel()
		spec, err := os.ReadFile(filepath.Join(docsDir, "worker-protocol.mdx"))
		require.NoError(t, err)
		for number, name := range workerv1.ErrorCode_name {
			listed := strings.Count(string(spec), "| `"+name+"` |")
			assert.Equal(t, number != 0, listed == 1, name)
		}
	})
}

func TestTables(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-013 a new release moves the rows of older versions and SDKs", func(t *testing.T) {
		t.Parallel()
		list, err := protocol.ParseReleaseList([]byte(`{
			"protocol": ["1.0", "1.1", "1.2"],
			"sdks": [
				{"sdk": "typescript", "version": "3.2.0", "protocol": "1.2"},
				{"sdk": "typescript", "version": "3.1.0", "protocol": "1.1"},
				{"sdk": "typescript", "version": "3.0.0", "protocol": "1.0"}
			]
		}`))
		require.NoError(t, err)
		assert.Equal(t, strings.Join([]string{
			"| Protocol version | What a current server does |",
			"|---|---|",
			"| `1.2` | Accepts it |",
			"| `1.1` | Accepts it, with a notice to upgrade |",
			"| `1.0` | Refuses it, upgrade required |",
			"",
		}, "\n"), versionTable(list.Protocol))
		assert.Equal(t, strings.Join([]string{
			"| SDK | From release | Protocol version | What a current server does |",
			"|---|---|---|---|",
			"| `typescript` | 3.2.0 | `1.2` | Accepts it |",
			"| `typescript` | 3.1.0 | `1.1` | Accepts it, with a notice to upgrade |",
			"| `typescript` | 3.0.0 | `1.0` | Refuses it, upgrade required |",
			"",
		}, "\n"), sdkTable(list))
	})
}

func TestRunWritesWhatIsStale(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-013 a hand edit in a table fails the check and is written back", func(t *testing.T) {
		t.Parallel()
		docs := t.TempDir()
		pages := map[string]string{}
		for _, name := range []string{"worker-protocol.mdx", "protocol-compat.mdx"} {
			committed, err := os.ReadFile(filepath.Join(docsDir, name))
			require.NoError(t, err)
			pages[name] = string(committed)
			require.NoError(t, os.WriteFile(filepath.Join(docs, name), committed, 0o600))
		}
		edited := filepath.Join(docs, "protocol-compat.mdx")
		require.NoError(t, os.WriteFile(edited, []byte(strings.Replace(pages["protocol-compat.mdx"], "| `1.0` | Accepts it |", "| `1.0` | Refuses it |", 1)), 0o600))

		require.ErrorIs(t, run(io.Discard, docs, fixturesDir, true), errStale)
		require.NoError(t, run(io.Discard, docs, fixturesDir, false))
		for name, want := range pages {
			got, err := os.ReadFile(filepath.Join(docs, name))
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}

		require.NoError(t, os.WriteFile(edited, []byte("no table"), 0o600))
		require.ErrorIs(t, run(io.Discard, docs, fixturesDir, true), errNoBlock)
	})

	t.Run("PROTO-012 a fixture gets its binary form once and keeps it", func(t *testing.T) {
		t.Parallel()
		fixtures := t.TempDir()
		worker := filepath.Join(fixtures, protocol.Current().Protocol.Supported()[0].String(), "worker")
		require.NoError(t, os.MkdirAll(worker, 0o755))
		source, target := filepath.Join(worker, "credits.json"), filepath.Join(worker, "credits.binpb")
		require.NoError(t, os.WriteFile(source, []byte(`{"credits":{"total":5}}`), 0o600))

		require.ErrorIs(t, run(io.Discard, docsDir, fixtures, true), errStale)
		assert.NoFileExists(t, target)
		require.NoError(t, run(io.Discard, docsDir, fixtures, false))
		recorded, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, []byte{0x32, 0x02, 0x08, 0x05}, recorded)

		require.NoError(t, os.WriteFile(source, []byte(`{"credits":{"total":6}}`), 0o600))
		require.NoError(t, run(io.Discard, docsDir, fixtures, false))
		kept, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, recorded, kept)

		require.NoError(t, os.WriteFile(filepath.Join(worker, "bad.json"), []byte(`{"nope":1}`), 0o600))
		require.Error(t, run(io.Discard, docsDir, fixtures, false))
	})
}
