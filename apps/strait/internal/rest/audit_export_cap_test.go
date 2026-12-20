package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// TestStreamAuditJSON_EmitsCapMarker verifies that the JSON streaming
// path stops at maxExportRows and emits a trailing _capped marker.
func TestStreamAuditJSON_EmitsCapMarker(t *testing.T) {
	t.Parallel()

	const rowCap int64 = 5

	ms := &APIStoreMock{
		GetRecordHeadFunc: auditTestRecordHead,
		StreamAuditEventsFunc: func(_ context.Context, _ string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			for i := range 20 {
				ev := &domain.AuditEvent{
					ID:        "ev-" + itoaBench(i),
					ProjectID: "proj-1",
					Action:    domain.AuditActionJobCreated,
					CreatedAt: time.Now(),
				}
				if err := fn(ev); err != nil {
					return err
				}
			}
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	var buf bytes.Buffer
	page, err := srv.streamAuditJSON(context.Background(), &buf, nil, false,
		"proj-1", record.ExportRequest{From: time.Now().Add(-time.Hour), To: time.Now(), Limit: rowCap})
	require.NoError(t, err)
	assert.NotEmpty(t, page.Next)
	assert.Equal(t, 5, page.Count)

	var parsed []map[string]any
	require.NoError(t, json.
		Unmarshal(buf.Bytes(), &parsed))
	require.Len(t, parsed,
		6)

	last := parsed[len(parsed)-1]
	assert.Equal(t, true, last["_capped"])
	assert.Equal(t, page.Next, last["next"])
}

// TestStreamAuditNDJSON_EmitsCapMarker same for ndjson path.
func TestStreamAuditNDJSON_EmitsCapMarker(t *testing.T) {
	t.Parallel()

	const rowCap int64 = 3

	ms := &APIStoreMock{
		GetRecordHeadFunc: auditTestRecordHead,
		StreamAuditEventsFunc: func(_ context.Context, _ string, _ store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error {
			for i := range 10 {
				ev := &domain.AuditEvent{
					ID:     "ev-" + itoaBench(i),
					Action: domain.AuditActionJobCreated,
				}
				if err := fn(ev); err != nil {
					return err
				}
			}
			return nil
		},
	}
	srv := newTestServer(t, ms, nil, nil)

	var buf bytes.Buffer
	page, err := srv.streamAuditNDJSON(context.Background(), &buf, nil, false,
		"proj-1", record.ExportRequest{From: time.Now().Add(-time.Hour), To: time.Now(), Limit: rowCap})
	require.NoError(t, err)
	assert.NotEmpty(t, page.Next)
	assert.Equal(t, 3, page.Count)
}

// itoaBench is a local int-to-string helper.
func itoaBench(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
