package docscheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// strait is apps/strait, seen from this package.
const strait = "../.."

var (
	// A code reference in the second column of a spec README's "What each action stands
	// for" table: a Go file under internal/, or a Go name with a capital letter in it
	// (Queries.moveRun, store.ReceiveSpawnWait, reapStale). Column names, tables and
	// statements such as runs.state have no capital letter and are not checked.
	specCodeFile  = regexp.MustCompile("`(internal/[A-Za-z0-9_./-]+\\.go)`")
	specCodeName  = regexp.MustCompile("`([A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)*)(?:\\(\\))?`")
	specTableHead = regexp.MustCompile(`(?mi)^##\s+What each (action|operator)`)
	specNextHead  = regexp.MustCompile(`(?m)^##\s`)
)

// specNamesNotInCode lists README references that are not Go declarations, with the
// reason. The list is short on purpose: a name that moved is a drift to fix, not to list.
var specNamesNotInCode = map[string]string{
	"UpdateRunStatus.runAlreadyMoved": "a nested name; both parts are checked on their own",
}

// goDeclarations collects every name declared under internal/ and cmd/: functions,
// methods, types, constants, variables, fields and interface methods that start a line.
func goDeclarations(t *testing.T) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	decl := regexp.MustCompile(`(?m)^\s*(?:func\s+(?:\([^)]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)|type\s+([A-Za-z_][A-Za-z0-9_]*)|(?:const|var)\s+([A-Za-z_][A-Za-z0-9_]*)|([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|:=|\([^)]*\)\s*[A-Za-z*\[\]( ,.]*$|\s+[A-Za-z*\[\]][^\n]*$))`)
	// Without this, a block that holds no other closing parenthesis reads as one call.
	blockHead := regexp.MustCompile(`(?m)^(?:const|var|type) \($`)
	for _, root := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(strait, root), func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") {
				return walkErr
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for _, m := range decl.FindAllStringSubmatch(blockHead.ReplaceAllString(string(body), ""), -1) {
				for _, name := range m[1:] {
					if name != "" {
						names[name] = true
					}
				}
			}
			return nil
		})
		require.NoError(t, err)
	}
	return names
}

// looksLikeGoName reports whether a README token names Go code rather than a model word, a
// column, an environment variable or a file. A name has an inner capital (reapStale,
// ReceiveSpawnWait, Queries.moveRun), or is a dotted name with a capital in one part.
func looksLikeGoName(token string) bool {
	if strings.HasPrefix(token, "internal.") || strings.HasSuffix(token, ".cfg") || strings.HasSuffix(token, ".tla") {
		return false
	}
	if token == strings.ToUpper(token) { // an environment variable
		return false
	}
	inner := regexp.MustCompile(`[a-z0-9][A-Z]`).MatchString(token)
	return inner || (strings.Contains(token, ".") && regexp.MustCompile(`[A-Z]`).MatchString(token))
}

// modelDeclarations returns the constants, variables and operators the spec of dir declares, so
// a README that names one of them (a constant such as NoRow) is not read as a reference to code.
func modelDeclarations(t *testing.T, dir string) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	decl := regexp.MustCompile(`(?m)^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:==|,|\(|$)`)
	files, err := filepath.Glob(filepath.Join(dir, "*.tla"))
	require.NoError(t, err)
	for _, file := range files {
		body, err := os.ReadFile(file)
		require.NoError(t, err)
		for _, m := range decl.FindAllStringSubmatch(string(body), -1) {
			names[m[1]] = true
		}
	}
	return names
}

// tableCodeCells returns the second cell of every row of the action table of a spec README.
func tableCodeCells(readme string) []string {
	start := specTableHead.FindStringIndex(readme)
	if start == nil {
		return nil
	}
	section := readme[start[1]:]
	if end := specNextHead.FindStringIndex(section); end != nil {
		section = section[:end[0]]
	}
	var cells []string
	for line := range strings.Lines(section) {
		cols := strings.Split(strings.TrimSpace(line), "|")
		if len(cols) < 4 || strings.Contains(cols[1], "---") {
			continue
		}
		cells = append(cells, cols[2])
	}
	return cells
}

// TestSpecREADMEsNameExistingCode is the cheap mechanical link between a model and its code:
// every Go file and Go name a spec README says an action stands for must still exist. A
// refactor that renames or deletes the function behind an action breaks this test, and the
// pull request then has to read the model again.
func TestSpecREADMEsNameExistingCode(t *testing.T) {
	t.Parallel()
	specs, err := filepath.Glob(filepath.Join(strait, "specs", "*", "README.md"))
	require.NoError(t, err)
	require.NotEmpty(t, specs)

	declared := goDeclarations(t)

	for _, readme := range specs {
		dir := filepath.Base(filepath.Dir(readme))
		t.Run("SPECS-020 "+dir, func(t *testing.T) {
			t.Parallel()
			body, err := os.ReadFile(readme)
			require.NoError(t, err)

			modelNames := modelDeclarations(t, filepath.Dir(readme))
			var missing []string
			for _, cell := range tableCodeCells(string(body)) {
				for _, m := range specCodeFile.FindAllStringSubmatch(cell, -1) {
					if _, statErr := os.Stat(filepath.Join(strait, m[1])); statErr != nil {
						missing = append(missing, m[1])
					}
				}
				for _, m := range specCodeName.FindAllStringSubmatch(cell, -1) {
					token := m[1]
					if !looksLikeGoName(token) || modelNames[token] {
						continue
					}
					if _, listed := specNamesNotInCode[token]; listed {
						continue
					}
					for part := range strings.SplitSeq(token, ".") {
						if regexp.MustCompile(`[A-Z]`).MatchString(part) && !declared[part] {
							missing = append(missing, token)
							break
						}
					}
				}
			}
			sort.Strings(missing)
			assert.Empty(t, missing, "%s names code that no longer exists; read the model again and fix the README", dir)
		})
	}
}
