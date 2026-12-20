package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// streamPermission is what every event stream asks for.
	streamPermission = domain.PermissionRunsRead

	// An open stream reads its caller again this often, so that it ends within a
	// minute after the key stops working or the person loses their access. The spread keeps the streams that a
	// deploy opened at once from asking together.
	streamKeyInterval = 45 * time.Second
	streamKeySpread   = 10 * time.Second
	streamKeyTimeout  = 2 * time.Second
)

// streamKey is what lets the caller of an open event stream in, read again while the stream is open: the API key or the
// person that opened it, directly or with a stream token that they asked for. A nil streamKey is a stream of another
// caller: it is never due.
type streamKey struct {
	server *Server
	scope  store.ProjectScope
	// keyID is the API key, and empty when a person opened the stream.
	keyID    string
	person   streamPerson
	resource access.Resource
	timer    *time.Timer
}

// streamPerson is the person behind a stream. sessionID is empty for one who signed in without the dashboard.
type streamPerson struct{ userID, sessionID string }

// streamKeyOf is what the request of ctx came with.
func (s *Server) streamKeyOf(ctx context.Context) *streamKey {
	keyID, person := streamKeyIDFromContext(ctx), streamPersonFromContext(ctx)
	if keyID == "" && person.userID == "" {
		return nil
	}
	scope, err := store.NewProjectScope(projectIDFromContext(ctx))
	if err != nil {
		slog.WarnContext(ctx, "stream does not check its caller again", "key_id", keyID, fieldError, err)
		return nil
	}
	resourceType, resourceID := resourceOfContext(ctx)
	return &streamKey{
		server: s, scope: scope, keyID: keyID, person: person, resource: access.Resource{Type: resourceType, ID: resourceID},
		timer: time.NewTimer(s.streamKeyDelay()),
	}
}

// streamKeyIDFromContext is the id of the key behind the request, or of the key
// that asked for its stream token.
func streamKeyIDFromContext(ctx context.Context) string {
	if id, ok := ctx.Value(ctxStreamTokenKeyIDKey).(string); ok {
		return id
	}
	return apiKeyIDFromContext(ctx)
}

// streamPersonFromContext is the person who signed the request in, or who asked for its stream token. The internal
// secret that names a person is not one.
func streamPersonFromContext(ctx context.Context) streamPerson {
	if person, ok := ctx.Value(ctxStreamTokenPersonKey).(streamPerson); ok {
		return person
	}
	if actor := accessActor(ctx); actor.Kind == access.KindUser {
		return streamPerson{userID: actor.ID, sessionID: actor.SessionID}
	}
	return streamPerson{}
}

func (s *Server) streamKeyDelay() time.Duration {
	if s.streamKeyEvery > 0 {
		return s.streamKeyEvery
	}
	return streamKeyInterval + rand.N(streamKeySpread) //nolint:gosec // jitter needs no cryptographic randomness
}

// due fires when the caller is to be read again.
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

// works reads the caller again and reports whether the stream goes on. Only what the
// database says ends a stream: while it cannot be asked, the stream stays open and
// asks again.
func (k *streamKey) works(ctx context.Context) bool {
	if k == nil {
		return true
	}
	ended, err := k.ended(ctx)
	if err != nil {
		slog.WarnContext(ctx, "stream could not check its caller again", "key_id", k.keyID, fieldError, err)
	}
	if ended {
		slog.InfoContext(ctx, "stream closed: its caller is not let in any more", "key_id", k.keyID)
		return false
	}
	k.timer.Reset(k.server.streamKeyDelay())
	return true
}

func (k *streamKey) ended(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, streamKeyTimeout)
	defer cancel()
	if k.keyID == "" {
		return k.personEnded(ctx)
	}
	key, err := k.server.apiKeyStore().GetAPIKeyByID(ctx, k.scope, k.keyID)
	switch {
	case errors.Is(err, store.ErrAPIKeyNotFound):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("read api key again: %w", err)
	}
	return key.LifetimeAt(k.server.authNow()) != domain.KeyLive, nil
}

// personEnded reports a person who signed out, left the organization, or has no permission for the stream any more.
func (k *streamKey) personEnded(ctx context.Context) (bool, error) {
	projectID := k.scope.ProjectID()
	if k.person.sessionID != "" {
		session := access.Session{ID: k.person.sessionID, UserID: k.person.userID, ProjectID: projectID}
		ended, err := access.SessionAuthenticator{Store: k.server.store}.Ended(ctx, session)
		if ended || err != nil {
			return ended, err
		}
	}
	actor := access.Actor{Kind: access.KindUser, ID: k.person.userID, ProjectID: projectID}
	err := access.Authorize(ctx, requestPermissions{s: k.server, fresh: true}, actor, access.Request{
		Permission: streamPermission, ProjectID: projectID, Resource: k.resource,
	})
	if errors.Is(err, access.ErrForbidden) {
		return true, nil
	}
	return false, err
}
