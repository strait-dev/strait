package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseValueRef(t *testing.T) {
	t.Parallel()
	valid := ValueRef{Key: "values/owner/value", Size: 1, SHA256: strings.Repeat("ab", 32)}
	with := func(change func(*ValueRef)) string {
		ref := valid
		change(&ref)
		document, err := json.Marshal(ref)
		require.NoError(t, err)
		return string(document)
	}

	got, err := ParseValueRef([]byte(with(func(*ValueRef) {})))
	require.NoError(t, err)
	assert.Equal(t, valid, got)

	for name, document := range map[string]string{
		"WFL-052 no document":           "",
		"WFL-052 no key":                with(func(r *ValueRef) { r.Key = "" }),
		"WFL-052 no size":               with(func(r *ValueRef) { r.Size = 0 }),
		"WFL-052 over the size limit":   with(func(r *ValueRef) { r.Size = MaxValueSize + 1 }),
		"WFL-052 a short hash":          with(func(r *ValueRef) { r.SHA256 = "ab" }),
		"WFL-052 an upper case hash":    with(func(r *ValueRef) { r.SHA256 = strings.Repeat("AB", 32) }),
		"WFL-052 a field of its own":    `{"url":"http://169.254.169.254","key":"k","size":1,"sha256":"` + valid.SHA256 + `"}`,
		"WFL-052 a second document":     with(func(*ValueRef) {}) + `{}`,
		"WFL-052 an oversized document": with(func(r *ValueRef) { r.Key = strings.Repeat("k", 1<<20) }),
	} {
		_, err := ParseValueRef([]byte(document))
		require.Error(t, err, name)
	}
}
