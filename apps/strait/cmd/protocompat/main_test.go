package main

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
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
	resultsDir  = "../../internal/workers/protocol/conformance"
)

func dirs(docs, fixtures string) paths {
	return paths{docs: docs, fixtures: fixtures, results: resultsDir}
}

func TestCommittedPagesAreCurrent(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-013 the tables in the docs equal the release list and the constants", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, run(io.Discard, protocol.Current(), dirs(docsDir, fixturesDir), true))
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

func TestSDK155AnSDKRowNeedsAPassingResult(t *testing.T) {
	t.Parallel()
	list, err := protocol.ParseReleaseList([]byte(`{"protocol": ["1.0"], "sdks": [{"sdk": "@strait/ts", "version": "0.7.0", "protocol": "1.0"}]}`))
	require.NoError(t, err)

	t.Run("SDK-155 a row without a committed passing result fails the check and writes nothing", func(t *testing.T) {
		t.Parallel()
		results := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(results, "strait-ts-0.7.0.json"), []byte(sdkResult(false)), 0o600))
		for _, check := range []bool{true, false} {
			err := run(io.Discard, list, paths{docs: t.TempDir(), fixtures: fixturesDir, results: results}, check)
			require.ErrorIs(t, err, protocol.ErrResultUntested)
			assert.Contains(t, err.Error(), "@strait/ts 0.7.0")
		}
	})

	t.Run("SDK-155 a row with a passing result passes", func(t *testing.T) {
		t.Parallel()
		results := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(results, "strait-ts-0.7.0.json"), []byte(sdkResult(true)), 0o600))
		require.NoError(t, protocol.CheckSDKResults(list, os.DirFS(results)))
	})

	t.Run("SDK-155 the committed results prove every row of releases.json", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, protocol.CheckSDKResults(protocol.Current(), os.DirFS(resultsDir)))
	})
}

// sdkResult is a result of @strait/ts 0.7.0 on protocol 1.0 that passed or not.
func sdkResult(passed bool) string {
	worker := `["1.0"]`
	if !passed {
		worker = `[]`
	}
	return `{"sdk": "@strait/ts", "version": "0.7.0", "strait_commit": "abc", "at": "2026-12-21T00:00:00Z",
		"protocols": {"worker": ` + worker + `, "workflow": ["1.0"]}, "passed": ` + strconv.FormatBool(passed) + `,
		"cases": [{"release": "1.0", "deployment": "one process", "mode": "worker", "name": "x", "passed": ` + strconv.FormatBool(passed) + `}]}`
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

		require.ErrorIs(t, run(io.Discard, protocol.Current(), dirs(docs, fixturesDir), true), errStale)
		require.NoError(t, run(io.Discard, protocol.Current(), dirs(docs, fixturesDir), false))
		for name, want := range pages {
			got, err := os.ReadFile(filepath.Join(docs, name))
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}

		require.NoError(t, os.WriteFile(edited, []byte("no table"), 0o600))
		require.ErrorIs(t, run(io.Discard, protocol.Current(), dirs(docs, fixturesDir), true), errNoBlock)
	})

	t.Run("PROTO-012 a fixture gets its binary form once and keeps it", func(t *testing.T) {
		t.Parallel()
		fixtures := t.TempDir()
		worker := filepath.Join(fixtures, protocol.Current().Protocol.Supported()[0].String(), "worker")
		require.NoError(t, os.MkdirAll(worker, 0o755))
		source, target := filepath.Join(worker, "credits.json"), filepath.Join(worker, "credits.binpb")
		require.NoError(t, os.WriteFile(source, []byte(`{"credits":{"total":5}}`), 0o600))

		require.ErrorIs(t, run(io.Discard, protocol.Current(), dirs(docsDir, fixtures), true), errStale)
		assert.NoFileExists(t, target)
		require.NoError(t, run(io.Discard, protocol.Current(), dirs(docsDir, fixtures), false))
		recorded, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, []byte{0x32, 0x02, 0x08, 0x05}, recorded)

		require.NoError(t, os.WriteFile(source, []byte(`{"credits":{"total":6}}`), 0o600))
		require.NoError(t, run(io.Discard, protocol.Current(), dirs(docsDir, fixtures), false))
		kept, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, recorded, kept)

		require.NoError(t, os.WriteFile(filepath.Join(worker, "bad.json"), []byte(`{"nope":1}`), 0o600))
		require.Error(t, run(io.Discard, protocol.Current(), dirs(docsDir, fixtures), false))
	})
}
