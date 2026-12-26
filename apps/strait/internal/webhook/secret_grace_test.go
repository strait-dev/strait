package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDeliverySecretGraceEdge_SEC052(t *testing.T) {
	t.Parallel()

	graceEnd := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	secrets := deliverySigningSecrets{current: "new-secret", previous: "old-secret", previousGraceExpires: &graceEnd}
	body := []byte(`{"event":"run.completed"}`)
	d := &domain.WebhookDelivery{ID: "whd-edge", Attempts: 1, MaxAttempts: 5}

	for _, tc := range []struct {
		name    string
		now     time.Time
		wantOld bool
	}{
		{"one second before the end", graceEnd.Add(-time.Second), true},
		{"one nanosecond before the end", graceEnd.Add(-time.Nanosecond), true},
		{"the grace end instant", graceEnd, false},
		{"one second after the end", graceEnd.Add(time.Second), false},
	} {
		t.Run("PROJ-055 previous secret header at "+tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "https://example.com/hook", http.NoBody)
			applyDeliverySignatureHeaders(req, d, body, "1700000000", secrets, tc.now)

			assert.NotEmpty(t, req.Header.Get("X-Strait-Signature"), "the current secret always signs")
			old := req.Header.Get("X-Strait-Signature-Old")
			if tc.wantOld {
				require.NotEmpty(t, old)
				assert.Equal(t, "v1="+ComputeTimestampedHMACSHA256("old-secret", "1700000000", body), old)
				assert.Equal(t, old, req.Header.Get("X-Webhook-Signature-Old"))
			} else {
				assert.Empty(t, old)
				assert.Empty(t, req.Header.Get("X-Webhook-Signature-Old"))
			}
		})
	}

	t.Run("PROJ-055 a previous secret with no grace end is never sent", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "https://example.com/hook", http.NoBody)
		applyDeliverySignatureHeaders(req, d, body, "1700000000",
			deliverySigningSecrets{current: "new-secret", previous: "old-secret"}, graceEnd)
		assert.Empty(t, req.Header.Get("X-Strait-Signature-Old"))
	})
}
