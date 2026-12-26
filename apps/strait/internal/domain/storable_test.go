package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckStorableJSON_DISP186(t *testing.T) {
	t.Parallel()
	nested := func(depth int) string { return strings.Repeat("[", depth) + strings.Repeat("]", depth) }
	for name, tc := range map[string]struct{ value, why string }{
		"plain":                       {value: `{"a":[1,-2.5,"x",true,null]}`},
		"an escaped backslash":        {value: `"a\\u0000"`},
		"a surrogate pair":            {value: `"\ud83d\ude00"`},
		"the largest number":          {value: `1e131071`},
		"a small zero":                {value: `0e-16383`},
		"deep":                        {value: nested(9900)},
		"too deep":                    {value: nested(9901), why: "nested too deep"},
		"a NUL":                       {value: `"a\u0000b"`, why: "NUL character"},
		"a NUL in a key":              {value: `{"\u0000":1}`, why: "NUL character"},
		"a NUL after a backslash":     {value: `"\\\u0000"`, why: "NUL character"},
		"half a pair":                 {value: `"\ud800"`, why: "surrogate pair"},
		"half a pair, then an escape": {value: `"\ud800\u0041"`, why: "surrogate pair"},
		"the second half alone":       {value: `"\udc00"`, why: "surrogate pair"},
		"a number too large":          {value: `1e131072`, why: "a number that is too large"},
		"too many decimal places":     {value: `[1e-16384]`, why: "too many decimal places"},
		"not UTF-8":                   {value: "\"\xff\"", why: "UTF-8"},
		"not JSON":                    {value: `{"a":`, why: "not valid JSON"},
		"nothing":                     {value: ``, why: "not valid JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := CheckStorableJSON([]byte(tc.value))
			if tc.why == "" {
				require.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.why)
		})
	}
}
