package protocol

import (
	"sync"
	"time"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// tokenRetryPause is how long a worker waits for the answer to a token refresh
// before it asks again.
const tokenRetryPause = 10 * time.Second

// TokenKeeper is the worker's side of the connection token: it keeps the newest one
// and says when to ask for the next. A worker gives it every message it receives
// and asks it for a message whenever it sends a heartbeat. The zero value holds no
// token. It is safe for concurrent use, because a worker reads and writes its
// stream in two goroutines.
type TokenKeeper struct {
	mu    sync.Mutex
	token string
	due   time.Time
}

// Receive keeps the token of a connected or connection_token message.
func (k *TokenKeeper) Receive(msg *workerv1.ServerMessage, now time.Time) {
	token := msg.GetConnectionToken()
	if token == nil {
		token = msg.GetConnected().GetConnectionToken()
	}
	if token.GetToken() == "" {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.token = token.GetToken()
	k.due = now.Add(time.Duration(token.GetRefreshAfterMs()) * time.Millisecond)
}

// Refresh returns the message that asks for the next token, or nil when it is not
// time yet.
func (k *TokenKeeper) Refresh(now time.Time) *workerv1.WorkerMessage {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.token == "" || now.Before(k.due) {
		return nil
	}
	k.due = now.Add(tokenRetryPause)
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TokenRefresh{
		TokenRefresh: &workerv1.TokenRefresh{Token: k.token},
	}}
}
