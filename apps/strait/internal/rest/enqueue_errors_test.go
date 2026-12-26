package rest

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/queue"
)

func TestDB039_UnpreparedRouteIsARetryableRefusal(t *testing.T) {
	t.Parallel()

	err := enqueueAPIError(fmt.Errorf("enqueue: %w", &queue.UnpreparedRoutesError{RouteKeys: []string{"http"}}))

	require.Error(t, err)
	var status huma.StatusError
	require.ErrorAs(t, err, &status)
	assert.Equal(t, http.StatusServiceUnavailable, status.GetStatus())
}
