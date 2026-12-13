package dispatch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFallback(t *testing.T) {
	t.Parallel()

	t.Run("DISP-073 the fallback sends the primary's key", func(t *testing.T) {
		t.Parallel()
		primary := NewFakeTarget(FakeAnswer{Err: ErrTargetUnreachable})
		fallback := NewFakeTarget()

		_, primaryErr := Call(context.Background(), primary, []byte(`{}`), testOptions())
		_, err := Fallback(context.Background(), fallback, []byte(`{}`), testOptions(), primaryErr)

		require.NoError(t, err)
		assert.Equal(t, primary.Calls()[0].Key, fallback.Calls()[0].Key)
	})

	t.Run("when both calls fail the error reports both", func(t *testing.T) {
		t.Parallel()
		fallback := NewFakeTarget(FakeAnswer{Err: &TargetRejectedError{Status: 503}})

		_, err := Fallback(context.Background(), fallback, nil, testOptions(), &TargetRejectedError{Status: 429})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "primary dispatch failed: endpoint returned 429")
		assert.Contains(t, err.Error(), "fallback dispatch failed: endpoint returned 503")
	})
}
