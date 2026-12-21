package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The seed refuses every STRAIT_ENV but development before it opens a connection, exits non-zero with the reason on
// stderr, and prints nothing on stdout. Q7 of the P8 plan: a seed that a production deploy cannot run.
func TestSeedDevRefusesOutsideDevelopment(t *testing.T) {
	for _, env := range []string{"", "production", "staging", "dev", "test", "Development"} {
		t.Run("STRAIT_ENV="+env, func(t *testing.T) {
			t.Setenv("STRAIT_ENV", env)
			t.Setenv("DATABASE_URL", "postgres://nobody@127.0.0.1:1/none")
			cmd := newSeedDevCommand()
			var stdout, stderr bytes.Buffer
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			cmd.SetArgs(nil)

			err := cmd.ExecuteContext(t.Context())

			require.ErrorIs(t, err, errSeedNotDevelopment)
			assert.Empty(t, stdout.String())
		})
	}
}

// The seed takes no flags and no arguments: the CLI runs it as `strait seed-dev` and nothing else.
func TestSeedDevTakesNoArguments(t *testing.T) {
	t.Setenv("STRAIT_ENV", "development")
	cmd := newSeedDevCommand()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"extra"})

	require.Error(t, cmd.ExecuteContext(t.Context()))
	assert.Empty(t, stdout.String())
}

// The root command knows seed-dev, so `strait seed-dev` is not read as flags of serve.
func TestSeedDevIsASubcommand(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []string{"seed-dev"}, normalizeLegacyArgs([]string{"seed-dev"}))
	found := false
	for _, sub := range newRootCommand().Commands() {
		found = found || sub.Name() == "seed-dev"
	}
	assert.True(t, found)
}
