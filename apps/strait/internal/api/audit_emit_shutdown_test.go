package api

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func auditShutdownContext() context.Context {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "actor-1")
	return context.WithValue(ctx, ctxActorTypeKey, "user")
}

// DUR-300: a request that finishes while the server shuts down still gets its
// audit entry. Close stops the drainer, so an emit that arrives afterwards must
// be written directly instead of dropped.
func TestDUR300_AuditEmitAfterCloseIsWrittenNotDropped(t *testing.T) {
	t.Parallel()

	t.Run("DUR-300 emit after Close is appended on the caller's goroutine", func(t *testing.T) {
		t.Parallel()
		var written atomic.Int32
		ms := &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error {
				written.Add(1)
				return nil
			}),
		}
		srv := newTestServer(t, ms, nil, nil)
		srv.Close()

		srv.emitAuditEventAsync(auditShutdownContext(), domain.AuditActionJobTriggered, "job", "j1", nil)

		assert.EqualValues(t, 1, written.Load(), "the entry for a change that committed must not be lost")
	})

	t.Run("DUR-300 emit racing Close loses no entry", func(t *testing.T) {
		t.Parallel()
		var written atomic.Int32
		ms := &APIStoreMock{
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error {
				written.Add(1)
				return nil
			}),
		}
		srv := newTestServer(t, ms, nil, nil)

		const emitters, perEmitter = 8, 50
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range emitters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range perEmitter {
					srv.emitAuditEventAsync(auditShutdownContext(), domain.AuditActionJobTriggered, "job", "j1", nil)
				}
			}()
		}
		close(start)
		srv.Close()
		wg.Wait()
		srv.Close() // a second Close waits for the drainer again; it must not lose or repeat entries

		require.EqualValues(t, emitters*perEmitter, written.Load(),
			"every emitted entry is written once, by the drainer or by the emitter")
	})
}
