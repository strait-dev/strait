package protocol

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type sdkNames struct {
	Parts      []string          `json:"parts"`
	Places     map[string]string `json:"places"`
	ErrorCodes []string          `json:"error_codes"`
	Names      []struct {
		Part      string   `json:"part"`
		On        string   `json:"on"`
		Word      string   `json:"word"`
		Arguments []string `json:"arguments"`
		Handler   []string `json:"handler"`
		Options   []string `json:"options"`
	} `json:"names"`
}

// The SDKs of all languages compare themselves with this list, so a mistake in it reaches each of them.
func TestSDK163_TheSharedNamesStandAlone(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "protocol", "sdk", "names.json"))
	require.NoError(t, err)
	var list sdkNames
	require.NoError(t, json.Unmarshal(body, &list))
	require.NotEmpty(t, list.Names)

	seen := map[string]bool{}
	usedParts, usedPlaces := map[string]bool{}, map[string]bool{}
	for i := range list.Names {
		name := &list.Names[i]
		full := name.On + "." + name.Word
		assert.False(t, seen[full], "%s is there twice", full)
		seen[full], usedParts[name.Part], usedPlaces[name.On] = true, true, true
		for _, words := range [][]string{{name.Word}, name.Arguments, name.Handler, name.Options} {
			for _, word := range words {
				assert.Regexp(t, `^[a-z][a-z0-9]*(_[a-z0-9]+)*$`, word, full)
			}
		}
	}
	for _, part := range list.Parts {
		assert.True(t, usedParts[part], "no name is of the part %s", part)
		delete(usedParts, part)
	}
	assert.Empty(t, usedParts, "parts that the list does not name")
	for place := range list.Places {
		assert.True(t, usedPlaces[place], "no name is on %s", place)
		delete(usedPlaces, place)
	}
	assert.Empty(t, usedPlaces, "places that the list does not name")
}

// An SDK links each of its errors to a page of the docs.
func TestSDK163_EverySharedErrorCodeHasAPage(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "protocol", "sdk", "names.json"))
	require.NoError(t, err)
	var list sdkNames
	require.NoError(t, json.Unmarshal(body, &list))
	require.NotEmpty(t, list.ErrorCodes)
	pages := filepath.Join("..", "..", "..", "..", "docs", "errors")
	for _, code := range list.ErrorCodes {
		short, marked := strings.CutPrefix(code, "strait.")
		assert.True(t, marked, code)
		_, long := os.Stat(filepath.Join(pages, code+".mdx"))
		_, bare := os.Stat(filepath.Join(pages, short+".mdx"))
		assert.True(t, long == nil || bare == nil, "%s has no page in apps/docs/errors", code)
	}
}
