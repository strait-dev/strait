package protocol

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestTokenKeeper(t *testing.T) {
	t.Parallel()

	t.Run("WRK-011 a worker refreshes the newest token when it is due, and asks again without an answer", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_800_000_000, 0)
		var keeper TokenKeeper
		assert.Nil(t, keeper.Refresh(now), "there is no token before connected")

		connected := &workerv1.Connected{ConnectionToken: &workerv1.ConnectionToken{Token: "first", RefreshAfterMs: 200_000}}
		keeper.Receive(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Connected{Connected: connected}}, now)
		keeper.Receive(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Ack{Ack: &workerv1.Acknowledged{Id: "w"}}}, now)
		assert.Nil(t, keeper.Refresh(now.Add(200*time.Second-1)))

		now = now.Add(200 * time.Second)
		refresh := keeper.Refresh(now)
		require.NotNil(t, refresh)
		assert.Equal(t, "first", refresh.GetTokenRefresh().GetToken())
		assert.Nil(t, keeper.Refresh(now), "one request is enough")
		assert.NotNil(t, keeper.Refresh(now.Add(tokenRetryPause)))

		next := &workerv1.ConnectionToken{Token: "second", RefreshAfterMs: 1_000}
		keeper.Receive(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_ConnectionToken{ConnectionToken: next}}, now)
		assert.Nil(t, keeper.Refresh(now))
		assert.Equal(t, "second", keeper.Refresh(now.Add(time.Second)).GetTokenRefresh().GetToken())
	})
}
