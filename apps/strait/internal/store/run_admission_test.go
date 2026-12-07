package store

import (
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdmissionLockErrors(t *testing.T) {
	t.Parallel()

	for _, code := range []string{"40P01", "55P03"} {
		require.ErrorIs(t, classifyAdmissionLockError(&pgconn.PgError{Code: code}), ErrAdmissionLockBusy, code)
	}
	assert.NotErrorIs(t, classifyAdmissionLockError(&pgconn.PgError{Code: "57014"}), ErrAdmissionLockBusy)
}
