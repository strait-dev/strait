package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/require"
)

// FAILOPEN-RUNTOKEN-1: revalidating a run token never passes on a missing
// run identity or a store that cannot report run state.
func TestRevalidateRunTokenState_FailsClosed(t *testing.T) {
	t.Parallel()

	statusOf := func(t *testing.T, err error) int {
		t.Helper()
		var se huma.StatusError
		require.ErrorAs(t, err, &se)
		return se.GetStatus()
	}

	t.Run("FAILOPEN-RUNTOKEN-1 no run in the context is refused", func(t *testing.T) {
		t.Parallel()
		s := &Server{store: &APIStoreMock{}}
		err := s.revalidateRunTokenState(context.Background())
		require.Error(t, err)
		require.Equal(t, http.StatusUnauthorized, statusOf(t, err))
	})

	t.Run("FAILOPEN-RUNTOKEN-2 a store without run state is refused", func(t *testing.T) {
		t.Parallel()
		// Embedding the interface hides the mock's GetRunTokenState.
		s := &Server{store: struct{ APIStore }{&APIStoreMock{}}}
		ctx := context.WithValue(context.Background(), ctxRunIDKey, "run-1")
		err := s.revalidateRunTokenState(ctx)
		require.Error(t, err)
		require.Equal(t, http.StatusUnauthorized, statusOf(t, err))
	})
}
