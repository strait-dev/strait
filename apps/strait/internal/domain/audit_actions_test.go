package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// WRK-049: handing a run to a worker is recorded on its worker task, not in the
// audit chain, so the emit path refuses the old action name.
func TestAuditActionRegistryHasNoTaskRouting(t *testing.T) {
	t.Parallel()

	assert.False(t, IsKnownAuditAction("worker.task_routed"))
	assert.True(t, IsKnownAuditAction(AuditActionWorkerConnected))
}
