package depguardcheck

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSharedPackages(t *testing.T) {
	t.Parallel()

	open := []string{
		"internal/domain", "internal/store", "internal/api/grpc/proto/workerv1", "internal/crypto",
		"internal/config", "internal/telemetry", "internal/testutil", "internal/errors",
	}

	t.Run("TOOL-029 every module may import the shared packages", func(t *testing.T) {
		t.Parallel()

		for _, u := range Units() {
			// rules is pure and keeps only domain and errors.
			if u.Kind != KindModule || u.Pure {
				continue
			}
			for _, dir := range open {
				assert.True(t, u.Permits(internalImport(dir)), "%s may not import %s", u.Name, dir)
			}
		}
	})

	t.Run("TOOL-029 domain, crypto and errors import no module", func(t *testing.T) {
		t.Parallel()

		checked := 0
		for _, u := range Units() {
			if u.Name != "domain" && u.Name != "crypto" && u.Name != "errors" {
				continue
			}
			checked++
			for _, other := range Units() {
				if other.Kind == KindShared {
					continue
				}
				assert.False(t, u.Permits(internalImport(other.Dir)), "%s may import %s", u.Name, other.Dir)
			}
		}
		require.Equal(t, 3, checked)
	})

	t.Run("TOOL-029 a shared package that reaches into a module is flagged", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{}
		for _, name := range []string{"domain", "crypto", "errors"} {
			file := "internal/" + name + "/a.go"
			files[file] = goSource(file, internalImport("internal/runs"))
		}
		findings := checkTree(t, files)
		for _, name := range []string{"domain", "crypto", "errors"} {
			requireFinding(t, findings, "internal/"+name+"/a.go", name, "strait/internal/runs")
		}

		out, clean := lint(t, writeTree(t, files), "depguard")
		require.False(t, clean, out)
		for _, name := range []string{"domain", "crypto", "errors"} {
			requireLintFinding(t, out, "internal/"+name+"/a.go", name, "strait/internal/runs")
		}
	})
}
