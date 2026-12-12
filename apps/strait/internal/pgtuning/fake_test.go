package pgtuning_test

import (
	"context"
	"errors"

	"strait/internal/pgtuning"
)

func failingReader(context.Context, []string) ([]pgtuning.Observed, error) {
	return nil, errors.New("connection refused")
}
