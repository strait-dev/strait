package dispatch

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFallback(t *testing.T) {
	t.Parallel()

	t.Run("DISP-136 a primary that spent its whole timeout leaves the fallback its own", func(t *testing.T) {
		t.Parallel()
		primary := NewFakeTarget(FakeAnswer{Block: true})
		fallback := NewFakeTarget()
		opts := testOptions()
		opts.Timeout = 50 * time.Millisecond

		_, primaryErr := Call(context.Background(), primary, nil, opts)
		require.ErrorIs(t, primaryErr, ErrCallTimedOut)

		_, err := Fallback(context.Background(), fallback, nil, opts, primaryErr)

		require.NoError(t, err)
		require.Len(t, fallback.Calls(), 1)
		assert.True(t, fallback.Calls()[0].Deadline.After(primary.Calls()[0].Deadline), "the fallback's time starts over")
	})

	t.Run("DISP-136 the run deadline caps the fallback too", func(t *testing.T) {
		t.Parallel()
		fallback := NewFakeTarget()
		opts := testOptions()
		opts.Timeout = time.Hour
		opts.Deadline = time.Now().Add(time.Minute)

		_, err := Fallback(context.Background(), fallback, nil, opts, ErrTargetUnreachable)

		require.NoError(t, err)
		assert.True(t, opts.Deadline.Equal(fallback.Calls()[0].Deadline))
	})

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
