//go:build integration

package rest

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/testutil/tasks"
)

// cutWriter fails after some bytes of an answer, as a server that dies while it sends does.
type cutWriter struct {
	http.ResponseWriter
	left int
}

func (w *cutWriter) Write(p []byte) (int, error) {
	if len(p) > w.left {
		return 0, errors.New("the server is gone")
	}
	w.left -= len(p)
	return w.ResponseWriter.Write(p)
}

// fullRun creates a run with as many rows of each part as a bundle takes.
func (b *bundleReader) fullRun(t *testing.T) string {
	t.Helper()
	run := b.run(t, func(r *domain.JobRun) { r.Status = domain.RunStateCompleted })
	b.exec(t, `INSERT INTO run_events (run_id, type, level, message, data, created_at)
		SELECT $1, 'log', 'info', repeat('called https://acme.test/orders?page=1 ', 5), jsonb_build_object('text', repeat(md5(n::text) || ' ', 60)), now() + n * interval '1 ms'
		FROM generate_series(1, $2::int) n`, run.ID, domain.DebugBundleEvents)
	b.exec(t, `INSERT INTO run_outputs (run_id, output_key, value, created_at)
		SELECT $1, 'k' || n, jsonb_build_object('text', repeat(md5(n::text) || ' ', 200)), now() FROM generate_series(1, $2::int) n`, run.ID, domain.DebugBundleOutputs)
	b.exec(t, `INSERT INTO run_checkpoints (run_id, sequence, state)
		SELECT $1, n, jsonb_build_object('text', repeat(md5(n::text) || ' ', 500)) FROM generate_series(1, $2::int) n`, run.ID, domain.DebugBundleCheckpoints)
	b.exec(t, `INSERT INTO run_resource_snapshots (run_id, memory_mb) SELECT $1, n FROM generate_series(1, $2::int) n`, run.ID, domain.DebugBundleResourceSnapshots)
	return run.ID
}

// manySecrets gives the project secrets that every text of a bundle is searched for.
func (b *bundleReader) manySecrets(t *testing.T, count int) {
	t.Helper()
	variables := make(map[string]string, count)
	for i := range count {
		variables[fmt.Sprintf("SECRET_%d", i)] = fmt.Sprintf("secret-value-%06d-of-the-project", i)
	}
	require.NoError(t, b.api.admin.CreateEnvironment(t.Context(), scopeOf(t, b.mine), &domain.Environment{
		Name: "many", Slug: "many", Variables: variables,
	}))
}

func TestDebugBundleStream(t *testing.T) {
	b := newBundleReader(t)
	const secrets = 200
	b.manySecrets(t, secrets)
	runID := b.fullRun(t)
	small := b.run(t, nil)
	b.exec(t, `INSERT INTO run_outputs (run_id, output_key, value) SELECT $1, 'k' || n, to_jsonb(repeat('x', 1000)) FROM generate_series(1, 200) n`, small.ID)
	open := func(t *testing.T, url, runID string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/v2/runs/"+publicid.Encode(domain.IDPrefixRun, runID)+"/debug-bundle", http.NoBody)
		require.NoError(t, err)
		req.Header = b.key.Clone()
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = res.Body.Close() })
		require.Equal(t, http.StatusOK, res.StatusCode)
		return res
	}

	t.Run("DBG-041 a full bundle arrives whole and takes under 64 MB of memory", func(t *testing.T) {
		server := httptest.NewUnstartedServer(b.api.srv)
		// A bundle takes longer to read than the server waits for a request, which is no reason to end it.
		server.Config.ReadTimeout = 250 * time.Millisecond
		server.Start()
		t.Cleanup(server.Close)
		var before, now runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)

		var peak uint64
		done := make(chan struct{})
		sampler := tasks.New(t)
		sampler.Go(func() {
			for {
				select {
				case <-done:
					return
				case <-time.After(2 * time.Millisecond):
					runtime.ReadMemStats(&now)
					peak = max(peak, now.HeapAlloc)
				}
			}
		})
		started := time.Now()
		res := open(t, server.URL, runID)
		first := time.Since(started)
		size, err := io.Copy(io.Discard, res.Body)
		took := time.Since(started)
		close(done)
		sampler.Wait()
		require.NoError(t, err)
		assert.Equal(t, res.ContentLength, size)
		assert.Greater(t, size, int64(64<<20), "the bundle is larger than the memory it may take")
		used := int64(peak) - int64(before.HeapAlloc)
		assert.Less(t, used, int64(64<<20))
		t.Logf("bundle of %d MB, %d secrets: first byte after %s, all after %s, %d MB of memory at most", size>>20, secrets, first, took, used>>20)
	})

	t.Run("DBG-041 a client can tell a bundle that stopped half way", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b.api.srv.ServeHTTP(&cutWriter{ResponseWriter: w, left: 100_000}, r)
		}))
		t.Cleanup(server.Close)
		res := open(t, server.URL, small.ID)
		size, err := io.Copy(io.Discard, res.Body)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Less(t, size, res.ContentLength)
	})

	t.Run("DBG-041 no file of a bundle is left behind", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("TMPDIR", dir)
		rec := b.get(b.key, small.ID)
		require.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, strings.HasSuffix(rec.Body.String(), "}\n"))
		entries, err := http.Dir(dir).Open("/")
		require.NoError(t, err)
		t.Cleanup(func() { _ = entries.Close() })
		names, err := entries.Readdir(-1)
		require.NoError(t, err)
		assert.Empty(t, names)
	})
}
