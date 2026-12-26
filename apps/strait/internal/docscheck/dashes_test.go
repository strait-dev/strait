package docscheck

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTOOL194_DashesAreCounted(t *testing.T) {
	t.Parallel()

	const em, en = "\u2014", "\u2013"

	t.Run("TOOL-194 an en or em dash in any text file is counted", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{
			"apps/strait/internal/a/a.go", "apps/strait/internal/a/a_test.go", "apps/app/src/a.tsx",
			".github/workflows/a.yml", ".env.example", "README.md", "apps/strait/migrations/000099_new.up.sql",
		} {
			assert.Equal(t, 2, CountDashes(name, []byte("a "+em+" b\n1"+en+"2 a-b -- c\n")), name)
		}
	})
	t.Run("TOOL-194 release notes, applied migrations and binary files are left alone", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{
			"CHANGELOG.md", "apps/strait/CHANGELOG.md", "apps/strait/migrations/v1/000144_a.up.sql",
			"apps/strait/migrations/000001_extensions_pgque.up.sql",
		} {
			assert.Zero(t, CountDashes(name, []byte(em)), name)
		}
		assert.Zero(t, CountDashes("apps/app/public/a.png", []byte("\xff\xd8"+em)))
	})
	t.Run("TOOL-194 a dash fails and names its file", func(t *testing.T) {
		t.Parallel()
		problems := CheckDashes(map[string]int{"new.go": 1, "clean.go": 0})
		require.Len(t, problems, 1)
		assert.Contains(t, problems[0], "new.go has 1 en or em dashes")
		assert.Empty(t, CheckDashes(nil))
	})
}

// TOOL-194: the guards run this on every change, whatever files it touches.
func TestNoFileHasADash(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..", "..", "..")
	list := exec.CommandContext(t.Context(), "git", "ls-files", "-z")
	list.Dir = root
	out, err := list.Output()
	require.NoError(t, err)

	found := make(map[string]int)
	checked := 0
	for name := range strings.SplitSeq(string(out), "\x00") {
		if name == "" {
			continue
		}
		full := filepath.Join(root, filepath.FromSlash(name))
		info, err := os.Lstat(full)
		if errors.Is(err, fs.ErrNotExist) {
			// Removed here and not yet in the index.
			continue
		}
		require.NoError(t, err)
		if !info.Mode().IsRegular() {
			continue
		}
		content, err := os.ReadFile(full)
		require.NoError(t, err)
		checked++
		if n := CountDashes(name, content); n > 0 {
			found[name] = n
		}
	}
	require.Greater(t, checked, 1000, "git listed too few files to be the repository")
	assert.Empty(t, CheckDashes(found))
}
