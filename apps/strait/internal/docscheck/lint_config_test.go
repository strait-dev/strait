package docscheck

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"
)

type lintConfig struct {
	Formatters struct {
		Enable []string `yaml:"enable"`
	} `yaml:"formatters"`
	Linters struct {
		Enable   []string `yaml:"enable"`
		Disable  []string `yaml:"disable"`
		Settings struct {
			NoLintLint struct {
				RequireExplanation bool `yaml:"require-explanation"` //nolint:tagliatelle // golangci-lint names this key with a dash.
				RequireSpecific    bool `yaml:"require-specific"`    //nolint:tagliatelle // golangci-lint names this key with a dash.
			} `yaml:"nolintlint"`
		} `yaml:"settings"`
	} `yaml:"linters"`
}

func readLintConfig(t *testing.T) lintConfig {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", ".golangci.yml"))
	require.NoError(t, err)
	var config lintConfig
	require.NoError(t, yaml.Unmarshal(raw, &config))
	return config
}

func TestTheLintConfig(t *testing.T) {
	t.Parallel()
	config := readLintConfig(t)

	t.Run("TOOL-130 the enabled linters are the agreed set", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, []string{
			"asasalint", "asciicheck", "bidichk", "bodyclose", "canonicalheader",
			"containedctx", "contextcheck", "copyloopvar", "cyclop", "depguard",
			"dupl", "dupword", "durationcheck", "embeddedstructfieldcheck",
			"errcheck", "errchkjson", "errname", "errorlint", "exhaustive",
			"exptostd", "fatcontext", "forbidigo", "forcetypeassert", "funcorder",
			"gocheckcompilerdirectives", "gocognit", "goconst", "gocritic",
			"gocyclo", "godot", "goprintffuncname", "gosec", "govet", "iface",
			"inamedparam", "ineffassign", "intrange", "maintidx", "makezero",
			"mirror", "misspell", "mnd", "modernize", "musttag", "nakedret",
			"nestif", "nilerr", "nilnesserr", "nilnil", "noctx", "nolintlint",
			"nosprintfhostport", "paralleltest", "perfsprint", "prealloc",
			"predeclared", "promlinter", "protogetter", "reassign", "recvcheck",
			"revive", "rowserrcheck", "sloglint", "spancheck", "sqlclosecheck",
			"staticcheck", "tagliatelle", "testifylint", "thelper", "tparallel",
			"unconvert", "unparam", "unused", "usestdlibvars", "usetesting",
			"wastedassign", "whitespace",
		}, config.Linters.Enable)
		assert.Equal(t, []string{"exhaustruct", "funlen", "lll", "testpackage", "varnamelen", "wsl_v5"}, config.Linters.Disable)
	})

	t.Run("TOOL-130 the formatters are gofumpt and gci", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, []string{"gofumpt", "gci"}, config.Formatters.Enable)
	})

	t.Run("TOOL-130 a nolint names its linter and its reason", func(t *testing.T) {
		t.Parallel()
		assert.True(t, config.Linters.Settings.NoLintLint.RequireExplanation)
		assert.True(t, config.Linters.Settings.NoLintLint.RequireSpecific)
	})
}
