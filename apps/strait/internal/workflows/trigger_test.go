package workflows

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestTriggerRefusalsWriteNothing(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		req   TriggerRequest
		code  string
		field string
	}{
		"a payload over the inline limit": {
			req:  TriggerRequest{Slug: "order", Payload: json.RawMessage(`"` + strings.Repeat("a", domain.InlineValueLimit) + `"`)},
			code: CodeTooLarge, field: "payload",
		},
		"a payload that is not JSON": {req: TriggerRequest{Slug: "order", Payload: json.RawMessage(`{"a":`)}, code: CodeBadRequest, field: "payload"},
		"an idempotency key too long": {
			req:  TriggerRequest{Slug: "order", IdempotencyKey: strings.Repeat("k", MaxIdempotencyKeyLength+1)},
			code: CodeBadRequest, field: "idempotency_key",
		},
		"a priority over 10":      {req: TriggerRequest{Slug: "order", Priority: 11}, code: CodeBadRequest, field: "priority"},
		"a start window too long": {req: TriggerRequest{Slug: "order", StartWithin: MaxStartWindow + time.Second}, code: CodeBadRequest, field: "ttl_secs"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, _, err := unitService(t, allowAll).Trigger(context.Background(), store.ProjectScope{}, &tc.req)
			refusal := registerRefusal(t, err)
			assert.Equal(t, tc.code, refusal.Code)
			assert.Equal(t, tc.field, refusal.Field)
		})
	}
}

func TestTriggerErrorsOfTheStore(t *testing.T) {
	t.Parallel()

	assert.Equal(t, CodeNotFound, registerRefusal(t, triggerError(store.ErrWorkflowNotFound)).Code)
	disabled := registerRefusal(t, triggerError(store.ErrWorkflowDisabled))
	assert.Equal(t, CodeConflict, disabled.Code)
	assert.Equal(t, 409, disabled.Status)
	assert.Equal(t, "payload", registerRefusal(t, triggerError(domain.ErrWorkflowInputInvalid)).Field)
}
