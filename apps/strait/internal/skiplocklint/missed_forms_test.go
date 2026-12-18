package skiplocklint

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestScanFindsTheClauseBuiltFromParts proves that a clause is found when a constant or a format
// holds a part of it.
func TestScanFindsTheClauseBuiltFromParts(t *testing.T) {
	t.Parallel()

	for name, body := range map[string]string{
		"a named constant":                     "package a\n\nconst skip = \"SKIP \"\nconst q = \"SELECT 1 FOR UPDATE \" + skip + \"LOCKED\"\n",
		"a format":                             "package a\n\nimport \"fmt\"\n\nvar q = fmt.Sprintf(\"SELECT 1 FOR UPDATE SKIP %s\", \"LOCKED\")\n",
		"a constant inside a function":         "package a\n\nfunc f() string {\n\tconst mode = \" SKIP\"\n\treturn \"FOR UPDATE\" + mode + \" LOCKED\"\n}\n",
		"a format with the verb in the middle": "package a\n\nimport \"fmt\"\n\nvar q = fmt.Sprintf(\"FOR UPDATE %[2]s%[1]s\", \" LOCKED\", \"SKIP\")\n",
		"a whole clause in a format":           "package a\n\nimport \"fmt\"\n\nvar q = fmt.Sprintf(\"SELECT %d FOR UPDATE SKIP LOCKED\", 1)\n",
		"an argument no verb takes":            "package a\n\nimport \"fmt\"\n\nvar q = fmt.Sprintf(\"SELECT 1\", \"FOR UPDATE SKIP LOCKED\")\n",
		"one constant used by two statements":  "package a\n\nconst claim = \" FOR UPDATE SKIP LOCKED\"\nconst p = \"SELECT 1\" + claim\nconst q = \"SELECT 2\" + claim\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Len(t, scanTree(t, map[string]string{"internal/a/q.go": body}), 1)
		})
	}
}

func TestTOOL291_AConstantOfAnotherPackage(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []Use{{File: "internal/a/q.go", Line: 5}}, scanTree(t, map[string]string{
		"internal/a/q.go": "package a\n\nimport \"strait/internal/b\"\n\nconst q = \"SELECT 1 FOR UPDATE SKIP \" + b.Mode\n",
		"internal/b/b.go": "package b\n\nconst Mode = \"LOCKED\"\n",
	}))
}

func TestTOOL291_OtherClausesAreNotFindings(t *testing.T) {
	t.Parallel()

	assert.Empty(t, scanTree(t, map[string]string{
		"internal/a/q.go": "package a\n\nimport \"fmt\"\n\nconst mode = \"NOWAIT\"\nconst q = \"SELECT 1 FOR UPDATE \" + mode\n\n" +
			"var p = fmt.Sprintf(\"skip %s, locked %d%%\", \"it\", 1)\n",
	}))
}
