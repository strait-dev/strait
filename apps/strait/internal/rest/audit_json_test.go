package rest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type auditJSONStruct struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

func TestMarshalAuditDetailsMatchesJSONMarshal(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 11, 12, 123456000, time.UTC)
	offset := time.Date(2026, 12, 14, 10, 11, 12, 0, time.FixedZone("x", 2*3600))
	cases := map[string]map[string]any{
		"nil":   nil,
		"empty": {},
		"scalars": {
			"z":    true,
			"s":    "plain",
			"html": "<a>&\"\\",
			"n":    nil,
			"i":    42,
			"i64":  int64(-7),
			"i32":  int32(3),
			"u":    "é",
		},
		"times": {
			"t":  now,
			"o":  offset,
			"p":  &now,
			"np": (*time.Time)(nil),
		},
		"collections": {
			"ss":     []string{"a", "b"},
			"nilss":  []string(nil),
			"any":    []any{"x", 1, true, nil, map[string]any{"k": "v"}},
			"nilany": []any(nil),
			"mapss":  map[string]string{"b": "2", "a": "1"},
			"nilmap": map[string]string(nil),
			"nested": map[string]any{"z": map[string]any{"b": 2, "a": 1}},
		},
		"raw": {
			"raw":   json.RawMessage(`{"a":1}`),
			"nil":   json.RawMessage(nil),
			"empty": json.RawMessage{},
		},
		"fallback": {
			"struct": auditJSONStruct{Name: "n", Age: 2},
			"float":  1.5,
			"ints":   []int{1, 2},
		},
	}
	for name, details := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want, wantErr := json.Marshal(details)
			got, gotErr := marshalAuditDetails(details)
			if wantErr != nil {
				require.Error(t, gotErr)
				return
			}
			require.NoError(t, gotErr)
			require.Equal(t, string(want), string(got))
		})
	}
}

func TestMarshalAuditDetailsRejectsInvalidRawJSON(t *testing.T) {
	t.Parallel()
	_, err := marshalAuditDetails(map[string]any{"raw": json.RawMessage(`{`)})
	require.ErrorIs(t, err, errInvalidAuditRawJSON)
}
