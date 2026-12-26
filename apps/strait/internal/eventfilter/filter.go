package eventfilter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/samber/lo"
)

const (
	maxFilterBytes      = 65_536
	maxPayloadBytes     = 1_048_576
	maxFilterConditions = 256
	maxFilterPathDepth  = 32
	maxFilterPathLength = 512
)

// FilterExpr defines filter conditions for event payloads.
type FilterExpr struct {
	Eq  [][2]string `json:"eq,omitempty"`
	Ne  [][2]string `json:"ne,omitempty"`
	Has []string    `json:"has,omitempty"`
}

// Eval evaluates a filter expression against a JSON payload.
// Returns true when all conditions pass (AND semantics).
// Empty/nil filter expression matches everything.
func Eval(filterExpr, payload json.RawMessage) (bool, error) {
	if len(filterExpr) == 0 || string(filterExpr) == "null" {
		return true, nil
	}
	if len(payload) > maxPayloadBytes {
		return false, fmt.Errorf("payload exceeds %d bytes", maxPayloadBytes)
	}

	expr, err := parseFilter(filterExpr)
	if err != nil {
		return false, err
	}

	data, err := decodePayload(payload)
	if err != nil {
		return false, fmt.Errorf("invalid payload: %w", err)
	}

	// Evaluate eq conditions.
	for _, cond := range expr.Eq {
		val := getField(data, cond[0])
		if !equalsText(val, cond[1]) {
			return false, nil
		}
	}

	// Evaluate ne conditions.
	for _, cond := range expr.Ne {
		val := getField(data, cond[0])
		if equalsText(val, cond[1]) {
			return false, nil
		}
	}

	// Evaluate has conditions.
	for _, field := range expr.Has {
		if getField(data, field) == nil {
			return false, nil
		}
	}

	return true, nil
}

// Validate reports why Eval would refuse a filter expression, whatever the
// payload. It is for refusing a filter where it is written down.
func Validate(filterExpr json.RawMessage) error {
	if len(filterExpr) == 0 || string(filterExpr) == "null" {
		return nil
	}
	_, err := parseFilter(filterExpr)
	return err
}

func parseFilter(filterExpr json.RawMessage) (FilterExpr, error) {
	if len(filterExpr) > maxFilterBytes {
		return FilterExpr{}, fmt.Errorf("filter expression exceeds %d bytes", maxFilterBytes)
	}
	var expr FilterExpr
	decoder := json.NewDecoder(bytes.NewReader(filterExpr))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&expr); err != nil {
		return FilterExpr{}, fmt.Errorf("invalid filter expression: %w", err)
	}
	if err := validateFilterExpr(expr); err != nil {
		return FilterExpr{}, err
	}
	return expr, nil
}

// decodePayload reads the payload with every number as the text it came in: a float holds no integer
// above 2^53.
func decodePayload(payload json.RawMessage) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var data map[string]any
	if err := decoder.Decode(&data); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("data after the payload")
	}
	return data, nil
}

// equalsText reports whether a value of the payload is the one a filter names. A number is compared by
// value with a text that spells a number, and every other value by its text.
func equalsText(val any, text string) bool {
	if number, ok := val.(json.Number); ok {
		order, isNumber := compareNumbers(number.String(), text)
		return isNumber && order == 0
	}
	return filterValueString(val) == text
}

func filterValueString(val any) string {
	switch v := val.(type) {
	case nil:
		return "<nil>"
	case string:
		return v
	case bool:
		return strconv.FormatBool(v)
	default:
		return fmt.Sprint(withFloats(v))
	}
}

// withFloats is a list or an object with its numbers as floats, which is the text stored filters on one
// are written against. A number that no float holds keeps its own text.
func withFloats(val any) any {
	switch v := val.(type) {
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f
		}
	case []any:
		return lo.Map(v, func(item any, _ int) any { return withFloats(item) })
	case map[string]any:
		return lo.MapValues(v, func(item any, _ string) any { return withFloats(item) })
	}
	return val
}

func validateFilterExpr(expr FilterExpr) error {
	if len(expr.Eq)+len(expr.Ne)+len(expr.Has) > maxFilterConditions {
		return fmt.Errorf("filter expression has too many conditions; max %d", maxFilterConditions)
	}
	for _, cond := range expr.Eq {
		if err := validatePath(cond[0]); err != nil {
			return err
		}
	}
	for _, cond := range expr.Ne {
		if err := validatePath(cond[0]); err != nil {
			return err
		}
	}
	for _, path := range expr.Has {
		if err := validatePath(path); err != nil {
			return err
		}
	}
	return nil
}

func validatePath(path string) error {
	if path == "" {
		return errors.New("filter path is required")
	}
	if len(path) > maxFilterPathLength {
		return fmt.Errorf("filter path exceeds %d bytes", maxFilterPathLength)
	}
	if pathSegmentCount(path) > maxFilterPathDepth {
		return fmt.Errorf("filter path exceeds %d segments", maxFilterPathDepth)
	}
	return nil
}

func pathSegmentCount(path string) int {
	segments := 1
	for i := range path {
		if path[i] == '.' {
			segments++
		}
	}
	return segments
}

// getField traverses a nested map by dot-separated path.
func getField(data map[string]any, path string) any {
	var current any = data
	for {
		part, rest, found := strings.Cut(path, ".")
		m, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current, ok = m[part]
		if !ok {
			return nil
		}
		if !found {
			return current
		}
		path = rest
	}
}
