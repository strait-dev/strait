//go:build integration

package rest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil/tasks"
)

// slowBody is a request body whose first read tells the test, and whose bytes come when the test says so.
type slowBody struct {
	reading func()
	send    <-chan struct{}
	body    io.Reader
}

func (b *slowBody) Read(p []byte) (int, error) {
	if b.reading != nil {
		b.reading()
		b.reading = nil
	}
	<-b.send
	return b.body.Read(p)
}

func (b *slowBody) Close() error { return nil }

// Callers that send their bodies slowly used to hold every connection of the trigger pool for as long as the server
// reads a request, and everybody else was refused.
func TestSlowBodiesHoldNoConnection_REST589(t *testing.T) {
	const slow, conns = 12, 4
	for _, gated := range []bool{false, true} {
		name := "REST-589 a trigger is served beside more slow bodies than connections"
		if gated {
			name += ", behind the admission gate"
		}
		t.Run(name, func(t *testing.T) {
			// Nothing is cached yet, so the checks before the handler read the database too.
			rig := newWireRig(t, wireOptions{bucket: standardBucket, maxConns: conns, gated: gated})
			project := rig.project(t, "slow", false)
			request := func(body io.ReadCloser) *httptest.ResponseRecorder {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/"+project.jobID+"/trigger", http.NoBody)
				req.Header.Set("Authorization", "Bearer "+project.key)
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				publicidtest.Customer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Body, r.ContentLength = body, -1
					rig.server.ServeHTTP(w, r)
				})).ServeHTTP(rec, req)
				return rec
			}

			send := make(chan struct{})
			var reading, answered atomic.Int64
			codes := make(chan int, slow)
			callers := tasks.New(t)
			for range slow {
				callers.Go(func() {
					codes <- request(&slowBody{
						reading: func() { reading.Add(1) }, send: send, body: strings.NewReader(`{"payload":{"n":1}}`),
					}).Code
					answered.Add(1)
				})
			}
			assert.Eventually(t, func() bool { return reading.Load()+answered.Load() == slow }, 5*time.Second, 5*time.Millisecond)
			assert.Equal(t, int64(slow), reading.Load(), "every slow request waits for its body")
			// The last use of the key is written behind the requests, on a connection of the same pool.
			assert.Eventually(t, func() bool { return rig.pool.Stat().AcquiredConns() == 0 }, 5*time.Second, 5*time.Millisecond,
				"a request that waits for its body holds no connection")

			beside := request(io.NopCloser(strings.NewReader(`{"payload":{"n":2}}`)))
			assert.Equal(t, http.StatusCreated, beside.Code, beside.Body.String())

			close(send)
			callers.Wait()
			close(codes)
			served := 0
			for code := range codes {
				if assert.Contains(t, []int{http.StatusCreated, http.StatusTooManyRequests}, code) && code == http.StatusCreated {
					served++
				}
			}
			assert.Positive(t, served)
			var stored int
			require.NoError(t, rig.db.Pool.QueryRow(t.Context(), "SELECT count(*) FROM runs WHERE project_id = $1::uuid", project.id).Scan(&stored))
			assert.Equal(t, served+1, stored, "a refused trigger stored nothing and a served one is stored")
		})
	}
}

// A handler may make anything of a statement that got no connection. The caller is told to come back all the same.
func TestTriggerWithoutAConnectionIsRefused_REST590(t *testing.T) {
	for _, gated := range []bool{false, true} {
		name := "REST-590 a trigger that finds every connection taken is a 429 and stores nothing"
		if gated {
			name += ", behind the admission gate"
		}
		t.Run(name, func(t *testing.T) {
			rig := newWireRig(t, wireOptions{bucket: standardBucket, maxConns: 4, gated: gated})
			project := rig.project(t, "full", false)
			warm := rig.trigger(project, "")
			require.Equal(t, http.StatusCreated, warm.Code, warm.Body.String())

			held := rig.pool.AcquireAllIdle(t.Context())
			for len(held) < 4 {
				conn, err := rig.pool.Acquire(t.Context())
				require.NoError(t, err)
				held = append(held, conn)
			}
			for _, key := range []string{"", "key"} {
				rec := rig.trigger(project, key)
				assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
				assert.NotEmpty(t, rec.Header().Get(headerRetryAfter))
				assert.Contains(t, rec.Body.String(), "database admission control throttled")
			}
			for _, conn := range held {
				conn.Release()
			}

			after := rig.trigger(project, "key")
			assert.Equal(t, http.StatusCreated, after.Code, "the refused trigger left nothing behind: "+after.Body.String())
			var stored int
			require.NoError(t, rig.db.Pool.QueryRow(t.Context(), "SELECT count(*) FROM runs WHERE project_id = $1::uuid", project.id).Scan(&stored))
			assert.Equal(t, 2, stored)
		})
	}
}
