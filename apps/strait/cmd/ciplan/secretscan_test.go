package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheSecretScanAlwaysHasCommitsToScan(t *testing.T) {
	t.Parallel()
	const zero = "0000000000000000000000000000000000000000"

	for name, tc := range map[string]struct {
		env  []string
		want string
	}{
		"a run by hand on the default branch":  {[]string{"REF_NAME=master", "PUSH_BEFORE="}, "--log-opts=head"},
		"the first push of the default branch": {[]string{"REF_NAME=master", "PUSH_BEFORE=" + zero}, "--log-opts=head"},
		"a push to the default branch":         {[]string{"REF_NAME=master", "PUSH_BEFORE=before"}, "--log-opts=before..head"},
		"a pull request":                       {[]string{"PR_BASE=base", "PR_HEAD=tip"}, "--log-opts=base..tip"},
	} {
		t.Run("TOOL-173 "+name, func(t *testing.T) {
			t.Parallel()
			home := t.TempDir()
			bin := filepath.Join(home, ".local", "bin")
			require.NoError(t, os.MkdirAll(bin, 0o750))
			stub(t, bin, "gitleaks", `printf '%s\n' "$@"`)
			env := append([]string{"HOME=" + home, "DEFAULT_BRANCH=master", "HEAD_SHA=head", "PR_HEAD="}, tc.env...)
			out, err := runScript(t, home, env, ".github/scripts/gitleaks.sh")
			require.NoError(t, err, out)
			assert.Contains(t, out, tc.want+"\n")
		})
	}
}
