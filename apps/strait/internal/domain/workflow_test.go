package domain

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStepKey(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../protocol/workflow/v1/testdata/vectors/step-keys.json")
	require.NoError(t, err)
	var vectors struct {
		Keys []struct {
			Name    string `json:"name"`
			Branch  string `json:"branch"`
			Step    string `json:"step"`
			Key     string `json:"key"`
			Counter int    `json:"counter"`
		} `json:"keys"`
	}
	require.NoError(t, json.Unmarshal(raw, &vectors))
	require.NotEmpty(t, vectors.Keys)
	for _, v := range vectors.Keys {
		key := StepKey(v.Branch, v.Step, v.Counter)
		assert.Equal(t, v.Key, hex.EncodeToString(key[:]), v.Name)
	}
}

func TestStepTypesAreTheOnesOfTheProtocol(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../protocol/workflow/v1/schemas/definitions.json")
	require.NoError(t, err)
	var definitions struct {
		Defs map[string]struct {
			Description string `json:"description"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal(raw, &definitions))
	listed, _, ok := strings.Cut(definitions.Defs["stepType"].Description, ".")
	require.True(t, ok)
	assert.ElementsMatch(t, strings.Split(listed, ", "), lo.Map(StepTypes(), func(s StepType, _ int) string { return string(s) }))
}
