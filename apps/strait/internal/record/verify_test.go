package record_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
)

type verifyFake struct {
	record.Store

	result      *domain.AuditChainVerification
	err         error
	incremental bool
}

func (f *verifyFake) VerifyAuditChain(context.Context, string) (*domain.AuditChainVerification, error) {
	return f.result, f.err
}

func (f *verifyFake) VerifyAuditChainIncremental(context.Context, string) (*domain.AuditChainVerification, error) {
	f.incremental = true
	return f.result, f.err
}

func TestVerifyOutcomes(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope(testutil.ID("verify-project"))
	require.NoError(t, err)

	t.Run("REC-070 a verifier that cannot run is an error, not a broken chain", func(t *testing.T) {
		t.Parallel()
		down := errors.New("database down")

		result, err := record.New(&verifyFake{err: down}).Verify(t.Context(), scope, false)
		require.ErrorIs(t, err, down)
		assert.Nil(t, result)
	})

	t.Run("REC-070 a broken chain is a result, not an error", func(t *testing.T) {
		t.Parallel()
		broken := &domain.AuditChainVerification{Valid: false, BrokenAtID: "entry"}

		result, err := record.New(&verifyFake{result: broken}).Verify(t.Context(), scope, false)
		require.NoError(t, err)
		assert.Equal(t, broken, result)
	})

	t.Run("a checkpointing verify records how far it got", func(t *testing.T) {
		t.Parallel()
		fake := &verifyFake{result: &domain.AuditChainVerification{Valid: true}}

		_, err := record.New(fake).Verify(t.Context(), scope, true)
		require.NoError(t, err)
		assert.True(t, fake.incremental)
	})

	t.Run("REC-105 no operation runs without a project scope", func(t *testing.T) {
		t.Parallel()
		log := record.New(&verifyFake{})

		_, err := log.Verify(t.Context(), store.ProjectScope{}, false)
		require.ErrorIs(t, err, store.ErrMissingScope)
		require.Error(t, log.Append(t.Context(), store.ProjectScope{}, &domain.AuditEvent{}))
		_, err = log.Export(t.Context(), store.ProjectScope{}, record.ExportRequest{}, nil)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
