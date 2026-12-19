package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// An open stream reads its API key again this often, so that it ends within a
	// minute after the key stops working. The spread keeps the streams that a
	// deploy opened at once from asking together.
	streamKeyInterval = 45 * time.Second
	streamKeySpread   = 10 * time.Second
	streamKeyTimeout  = 2 * time.Second
)

// streamKey is the API key an event stream was opened with, directly or with a
// stream token that the key asked for. A nil streamKey is a stream of another
// caller: it is never due.
type streamKey struct {
	server *Server
	scope  store.ProjectScope
	id     string
	timer  *time.Timer
}

// streamKeyOf is the key that the request of ctx came with.
func (s *Server) streamKeyOf(ctx context.Context) *streamKey {
	id := streamKeyIDFromContext(ctx)
	if id == "" {
		return nil
	}
	scope, err := store.NewProjectScope(projectIDFromContext(ctx))
	if err != nil {
		slog.WarnContext(ctx, "stream does not check its api key again", "key_id", id, fieldError, err)
		return nil
	}
	return &streamKey{server: s, scope: scope, id: id, timer: time.NewTimer(s.streamKeyDelay())}
}

// streamKeyIDFromContext is the id of the key behind the request, or of the key
// that asked for its stream token.
func streamKeyIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(ctxStreamTokenKeyIDKey).(string); ok {
		return id
	}
	return apiKeyIDFromContext(ctx)
}

func (s *Server) streamKeyDelay() time.Duration {
	if s.streamKeyEvery > 0 {
		return s.streamKeyEvery
	}
	return streamKeyInterval + rand.N(streamKeySpread) //nolint:gosec // jitter needs no cryptographic randomness
}

// due fires when the key is to be read again.
func (k *streamKey) due() <-chan time.Time {
	if k == nil {
		return nil
	}
	return k.timer.C
}

func (k *streamKey) stop() {
	if k != nil {
		k.timer.Stop()
	}
}

// works reads the key again and reports whether the stream goes on. Only what the
// database says ends a stream: while it cannot be asked, the stream stays open and
// asks again.
func (k *streamKey) works(ctx context.Context) bool {
	if k == nil {
		return true
	}
	ended, err := k.ended(ctx)
	if err != nil {
		slog.WarnContext(ctx, "stream could not read its api key again", "key_id", k.id, fieldError, err)
	}
	if ended {
		slog.InfoContext(ctx, "stream closed: its api key no longer works", "key_id", k.id)
		return false
	}
	k.timer.Reset(k.server.streamKeyDelay())
	return true
}

func (k *streamKey) ended(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, streamKeyTimeout)
	defer cancel()
	key, err := k.server.apiKeyStore().GetAPIKeyByID(ctx, k.scope, k.id)
	switch {
	case errors.Is(err, store.ErrAPIKeyNotFound):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("read api key again: %w", err)
	}
	return key.LifetimeAt(k.server.authNow()) != domain.KeyLive, nil
}
