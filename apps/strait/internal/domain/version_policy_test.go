package domain

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionPolicy_IsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		policy VersionPolicy
		want   bool
	}{
		{VersionPolicyPin, true},
		{VersionPolicyLatest, true},
		{VersionPolicyMinor, true},
		{VersionPolicy(""), false},
		{VersionPolicy("invalid"), false},
		{VersionPolicy("PIN"), false},
		{VersionPolicy("Latest"), false},
		{VersionPolicy(" pin"), false},
	}

	for _, tt := range tests {
		name := string(tt.policy)
		if name == "" {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.policy.IsValid())
		})
	}
}

func TestVersionPolicy_JSONRoundtrip(t *testing.T) {
	t.Parallel()

	type wrapper struct {
		Policy VersionPolicy `json:"policy"`
	}

	for _, policy := range []VersionPolicy{VersionPolicyPin, VersionPolicyLatest, VersionPolicyMinor} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()
			w := wrapper{Policy: policy}
			data, err := json.Marshal(w)
			require.NoError(t, err)

			var got wrapper
			require.NoError(t, json.
				Unmarshal(data, &got),
			)
			require.Equal(t, policy,
				got.Policy,
			)
		})
	}
}
