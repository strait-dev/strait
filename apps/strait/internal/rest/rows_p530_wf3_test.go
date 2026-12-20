package rest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WFL-086: the limit of an event payload is the one of a request payload, 5 MiB: a payload at the limit is taken,
// one byte more is refused (the payload saved inline in the journal row of the wait is
// TestWFL086_AnEventPayloadAtTheEventLimitIsSavedInline).
func TestValidatePayloadSize_WFL086_AnEventPayloadIsTakenAtTheLimitAndRefusedOver(t *testing.T) {
	t.Parallel()
	body := func(size int) json.RawMessage {
		return json.RawMessage(`{"data":"` + strings.Repeat("x", size-len(`{"data":""}`)) + `"}`)
	}
	require.NoError(t, validatePayloadSize(body(maxPayloadSize)))
	assert.Error(t, validatePayloadSize(body(maxPayloadSize+1)))
}
