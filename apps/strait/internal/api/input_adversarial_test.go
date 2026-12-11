package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// -- JSON decoding adversarial tests.

func TestDecodeBody_DeeplyNestedObject_REST015(t *testing.T) {
	t.Parallel()
	depth := 1000
	buf := strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(buf))
	r.Header.Set("Content-Type", "application/json")
	srv := &Server{maxRequestBodySize: 1048576}
	_, _ = decodeBodyInto[map[string]any](srv, r)
}

func TestDecodeBody_InvalidUTF8_REST013(t *testing.T) {
	t.Parallel()
	data := []byte{0xff, 0xfe, 0xfd}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(data))
	r.Header.Set("Content-Type", "application/json")
	srv := &Server{maxRequestBodySize: 1048576}
	_, err := decodeBodyInto[map[string]any](srv, r)
	require.Error(t, err)
}

func TestDecodeBody_NullBytes_REST014(t *testing.T) {
	t.Parallel()
	data := []byte(`{"key` + "\x00" + `":"val"}`)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(data))
	r.Header.Set("Content-Type", "application/json")
	srv := &Server{maxRequestBodySize: 1048576}
	_, _ = decodeBodyInto[map[string]any](srv, r)
}

func TestDecodeBody_HugeArray_REST016(t *testing.T) {
	t.Parallel()
	var sb strings.Builder
	sb.WriteString("[")
	for i := range 100000 {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("1")
	}
	sb.WriteString("]")
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(sb.String()))
	r.Header.Set("Content-Type", "application/json")
	srv := &Server{maxRequestBodySize: 10 * 1024 * 1024}
	_, _ = decodeBodyInto[[]any](srv, r)
}

func TestDecodeBody_EmptyBody_REST011(t *testing.T) {
	t.Parallel()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(""))
	r.Header.Set("Content-Type", "application/json")
	srv := &Server{maxRequestBodySize: 1048576}
	_, _ = decodeBodyInto[map[string]any](srv, r)
}

func TestDecodeBody_BodyExceedsMaxSize_REST017(t *testing.T) {
	t.Parallel()
	body := `{"k":"` + strings.Repeat("x", 1016) + `"}`
	decode := func(limit int64) error {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		_, err := decodeBodyInto[map[string]any](&Server{maxRequestBodySize: limit}, r)
		return err
	}

	require.NoError(t, decode(int64(len(body))))
	var tooLarge *http.MaxBytesError
	require.ErrorAs(t, decode(int64(len(body))-1), &tooLarge)
}

func FuzzDecodeBodyAdversarial_REST028(f *testing.F) {
	f.Add([]byte("\x00\x01\x02\x03"))
	f.Add([]byte(`{"a":"\u0000"}`))
	f.Add([]byte(`{"` + strings.Repeat("a", 1000) + `":1}`))
	f.Add([]byte(`[[[[[[[[[[[[[[[[[[[[[`))
	f.Add([]byte{0xff, 0xfe})

	f.Fuzz(func(t *testing.T, data []byte) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(data))
		r.Header.Set("Content-Type", "application/json")
		srv := &Server{maxRequestBodySize: 1048576}
		_, _ = decodeBodyInto[map[string]any](srv, r)
	})
}

// -- Pagination adversarial tests.

func TestPagination_NegativeLimit_REST120(t *testing.T) {
	t.Parallel()
	_, _, err := parsePaginationFromStrings("-1", "")
	require.Error(t, err)
}

func TestPagination_OverflowLimit_REST119(t *testing.T) {
	t.Parallel()
	_, _, err := parsePaginationFromStrings(strconv.Itoa(math.MaxInt64), "")
	require.NoError(t, err)
}

func TestPagination_ExtremeDateCursor(t *testing.T) {
	t.Parallel()
	_, cursor, err := parsePaginationFromStrings("10", "9999-12-31T23:59:59.999999999Z")
	require.NoError(t, err)
	require.NotNil(t, cursor)
}

func TestPagination_EmptyCursor_REST118(t *testing.T) {
	t.Parallel()
	limit, cursor, err := parsePaginationFromStrings("", "")
	require.NoError(t, err)
	require.Nil(t, cursor)
	require.Equal(t, defaultPageLimit,

		limit)
}

func TestPagination_MalformedCursor(t *testing.T) {
	t.Parallel()
	_, _, err := parsePaginationFromStrings("10", "not-a-date")
	require.Error(t, err)
}

func FuzzPaginationParams_REST126(f *testing.F) {
	f.Add("10", "2024-01-01T00:00:00Z")
	f.Add("-1", "")
	f.Add("0", "invalid")
	f.Add("999999999999", "9999-12-31T23:59:59Z")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, limitStr, cursorStr string) {
		_, _, _ = parsePaginationFromStrings(limitStr, cursorStr)
	})
}

// -- Tag validation adversarial tests.

func TestValidateTags_ControlCharacters(t *testing.T) {
	t.Parallel()
	tags := map[string]string{"\x01\x02\x03": "val"}
	// Control characters are currently accepted by validateTags.
	err := validateTags(tags)
	require.NoError(t, err)
}

func TestValidateTags_NullByteInKey(t *testing.T) {
	t.Parallel()
	tags := map[string]string{"key\x00injected": "val"}
	err := validateTags(tags)
	require.NoError(t, err)
}

func TestValidateTags_CombiningChars(t *testing.T) {
	t.Parallel()
	// Combining character: e + combining acute accent.
	tags := map[string]string{"e\u0301": "val"}
	err := validateTags(tags)
	require.NoError(t, err)
}

func TestValidateTags_BoundaryKeyLength(t *testing.T) {
	t.Parallel()
	t.Run("exactly_64", func(t *testing.T) {
		t.Parallel()
		key := strings.Repeat("a", 64)
		err := validateTags(map[string]string{key: "val"})
		require.NoError(t, err)
	})
	t.Run("65_chars", func(t *testing.T) {
		t.Parallel()
		key := strings.Repeat("a", 65)
		err := validateTags(map[string]string{key: "val"})
		require.Error(t, err)
	})
}

func TestValidateTags_BoundaryValueLength(t *testing.T) {
	t.Parallel()
	t.Run("exactly_256", func(t *testing.T) {
		t.Parallel()
		val := strings.Repeat("b", 256)
		err := validateTags(map[string]string{"key": val})
		require.NoError(t, err)
	})
	t.Run("257_chars", func(t *testing.T) {
		t.Parallel()
		val := strings.Repeat("b", 257)
		err := validateTags(map[string]string{"key": val})
		require.Error(t, err)
	})
}

func FuzzValidateTagsAdversarial(f *testing.F) {
	f.Add("key", "value")
	f.Add("\x00", "\x00")
	f.Add(strings.Repeat("x", 100), strings.Repeat("y", 300))
	f.Add("e\u0301", "val")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, key, value string) {
		tags := map[string]string{key: value}
		_ = validateTags(tags)
	})
}

// -- Payload schema depth limit tests.

func buildNestedSchema(depth int) json.RawMessage {
	if depth <= 0 {
		return json.RawMessage(`{"type":"string"}`)
	}
	inner := buildNestedSchema(depth - 1)
	return json.RawMessage(fmt.Sprintf(`{"type":"object","properties":{"a":%s}}`, string(inner)))
}

func buildNestedPayload(depth int) json.RawMessage {
	if depth <= 0 {
		return json.RawMessage(`"leaf"`)
	}
	inner := buildNestedPayload(depth - 1)
	return json.RawMessage(fmt.Sprintf(`{"a":%s}`, string(inner)))
}

func TestPayloadSchema_RecursionDepthLimit(t *testing.T) {
	t.Parallel()
	schema := buildNestedSchema(50)
	payload := buildNestedPayload(50)
	err := validatePayloadAgainstSchema(payload, schema)
	require.Error(t, err)
	require.Contains(t, err.
		Error(), "maximum schema nesting depth")
}

func TestPayloadSchema_AtExactLimit(t *testing.T) {
	t.Parallel()
	// maxSchemaDepth levels should pass (depth goes from 0 to maxSchemaDepth, check is >).
	schema := buildNestedSchema(maxSchemaDepth)
	payload := buildNestedPayload(maxSchemaDepth)
	err := validatePayloadAgainstSchema(payload, schema)
	require.NoError(t, err)
}

func TestPayloadSchema_OneOverLimit(t *testing.T) {
	t.Parallel()
	schema := buildNestedSchema(maxSchemaDepth + 1)
	payload := buildNestedPayload(maxSchemaDepth + 1)
	err := validatePayloadAgainstSchema(payload, schema)
	require.Error(t, err)
	require.Contains(t, err.
		Error(), "maximum schema nesting depth")
}

func TestPayloadSchema_LargeArray(t *testing.T) {
	t.Parallel()
	items := make([]int, 0, 10000)
	for i := range 10000 {
		items = append(items, i)
	}
	payload := mustJSONBytes(t, items)
	schema := json.RawMessage(`{"type":"array","items":{"type":"number"}}`)
	err := validatePayloadAgainstSchema(payload, schema)
	require.NoError(t, err)
}

func FuzzPayloadSchemaDepth(f *testing.F) {
	f.Add(5)
	f.Add(0)
	f.Add(32)
	f.Add(50)
	f.Add(100)

	f.Fuzz(func(t *testing.T, depth int) {
		if depth < 0 || depth > 200 {
			return
		}
		schema := buildNestedSchema(depth)
		payload := buildNestedPayload(depth)
		_ = validatePayloadAgainstSchema(payload, schema)
	})
}

// -- ID format validation tests.

func TestValidateIDFormat_PathTraversal_REST031(t *testing.T) {
	t.Parallel()
	err := validateIDFormat("../../etc/passwd")
	require.Error(t, err)
}

func TestValidateIDFormat_EmptyID(t *testing.T) {
	t.Parallel()
	err := validateIDFormat("")
	require.Error(t, err)
}

func TestValidateIDFormat_ExtremelyLong(t *testing.T) {
	t.Parallel()
	err := validateIDFormat(strings.Repeat("a", 10000))
	require.Error(t, err)
}

func TestValidateIDFormat_NullByte(t *testing.T) {
	t.Parallel()
	err := validateIDFormat("job\x00-123")
	require.Error(t, err)
}

func TestValidateIDFormat_ValidNanoid(t *testing.T) {
	t.Parallel()
	err := validateIDFormat("abc123def456")
	require.NoError(t, err)
}

func TestValidateIDFormat_SlashInID(t *testing.T) {
	t.Parallel()
	err := validateIDFormat("job/123")
	require.Error(t, err)
}

func TestValidateIDFormat_ExactMaxLength(t *testing.T) {
	t.Parallel()
	err := validateIDFormat(strings.Repeat("a", maxIDLength))
	require.NoError(t, err)
}

func TestValidateIDFormat_OneOverMaxLength(t *testing.T) {
	t.Parallel()
	err := validateIDFormat(strings.Repeat("a", maxIDLength+1))
	require.Error(t, err)
}

// -- Cursor time parsing edge cases.

func TestPagination_UnixEpochCursor(t *testing.T) {
	t.Parallel()
	_, cursor, err := parsePaginationFromStrings("10", "1970-01-01T00:00:00Z")
	require.NoError(t, err)
	require.False(t, cursor == nil ||
		!cursor.CreatedAt.Equal(time.Date(1970, 1, 1, 0, 0,
			0, 0, time.
				UTC)))
}

func TestPagination_ZeroLimit(t *testing.T) {
	t.Parallel()
	_, _, err := parsePaginationFromStrings("0", "")
	require.Error(t, err)
}

// decodeBodyInto decodes the body of r as the huma bridge decodes a request's.
func decodeBodyInto[T any](srv *Server, r *http.Request) (T, error) {
	var input struct{ Body T }
	err := decodeBody(srv, r, &input)
	return input.Body, err
}
