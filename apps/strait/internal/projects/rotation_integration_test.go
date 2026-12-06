//go:build integration

package projects_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"strait/internal/crypto"
	"strait/internal/crypto/keyprovidertest"
	"strait/internal/crypto/kmsfake"
	"strait/internal/projects"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// rotationSteps drives one adapter through a rotation: keys returns the
// provider before it, rotate the provider that holds the new and old versions,
// and retire the provider once the old version is gone.
type rotationSteps struct {
	name  string
	setup func(t *testing.T) (keys crypto.KeyProvider, rotate func() crypto.KeyProvider, retire func() crypto.KeyProvider)
}

func rotationAdapters() []rotationSteps {
	return []rotationSteps{
		{
			name: crypto.LocalKeyProviderName,
			setup: func(t *testing.T) (crypto.KeyProvider, func() crypto.KeyProvider, func() crypto.KeyProvider) {
				t.Helper()
				oldKey, newKey := keyprovidertest.RandomLocalKey(t), keyprovidertest.RandomLocalKey(t)
				build := func(current crypto.Secret, previous ...crypto.Secret) crypto.KeyProvider {
					keys, err := crypto.NewLocalKeyProvider(current, previous...)
					require.NoError(t, err)
					return keys
				}
				return build(oldKey),
					func() crypto.KeyProvider { return build(newKey, oldKey) },
					func() crypto.KeyProvider { return build(newKey) }
			},
		},
		{
			name: crypto.KMSKeyProviderName,
			setup: func(t *testing.T) (crypto.KeyProvider, func() crypto.KeyProvider, func() crypto.KeyProvider) {
				t.Helper()
				fake := kmsfake.New()
				t.Cleanup(fake.Close)
				arn := fake.CreateKey()
				oldVersion := fake.CurrentMaterial(arn)
				keys, err := crypto.NewKMSKeyProvider(fake.Client(), crypto.KMSKeys{Default: arn})
				require.NoError(t, err)
				return keys,
					func() crypto.KeyProvider { fake.Rotate(arn); return keys },
					func() crypto.KeyProvider { fake.RemoveMaterial(arn, oldVersion); return keys }
			},
		},
	}
}

func versionUnavailableCount(t *testing.T, reader sdkmetric.Reader) int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	var total int64
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "strait_seal_key_version_unavailable_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				total += point.Value
			}
		}
	}
	return total
}

// TestSealKeyRotation is serial: it installs a global meter provider.
func TestSealKeyRotation(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	for _, adapter := range rotationAdapters() {
		t.Run(adapter.name, func(t *testing.T) {
			column := newSealedColumn(t)
			var logged bytes.Buffer
			logger := projects.WithSealLogger(slog.New(slog.NewJSONHandler(&logged, nil)))
			keys, rotate, retire := adapter.setup(t)

			before := projects.NewSealer(keys, fastRetry(), logger)
			old, err := before.Seal(t.Context(), sealScope, []byte("sealed before rotation"))
			require.NoError(t, err)
			column.store(t, "old", old)

			after := projects.NewSealer(rotate(), fastRetry(), logger)
			fresh, err := after.Seal(t.Context(), sealScope, []byte("sealed after rotation"))
			require.NoError(t, err)
			column.store(t, "new", fresh)

			t.Run("PROJ-068 old values open without re-encryption and new values use the new version", func(t *testing.T) {
				got, err := after.Open(t.Context(), sealScope, column.load(t, "old"))
				require.NoError(t, err)
				assert.Equal(t, "sealed before rotation", string(got))
				assert.NotEqual(t, old.KeyVersion, fresh.KeyVersion)
				assert.Equal(t, old, column.load(t, "old"), "the stored value is untouched")
			})

			retired := projects.NewSealer(retire(), fastRetry(), logger)

			t.Run("PROJ-069 a removed version is a typed error with an alert, and other values open", func(t *testing.T) {
				alertsBefore := versionUnavailableCount(t, reader)

				got, err := retired.Open(t.Context(), sealScope, column.load(t, "old"))

				require.ErrorIs(t, err, projects.ErrKeyVersionUnavailable)
				require.ErrorIs(t, err, projects.ErrOpenUnavailable)
				assert.Nil(t, got)
				assert.Equal(t, alertsBefore+1, versionUnavailableCount(t, reader))
				assert.Contains(t, logged.String(), `"level":"ERROR"`)
				assert.Contains(t, logged.String(), old.KeyVersion)

				got, err = retired.Open(t.Context(), sealScope, column.load(t, "new"))
				require.NoError(t, err)
				assert.Equal(t, "sealed after rotation", string(got))
			})
		})
	}
}
