package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"

	otter "github.com/maypok86/otter/v2"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// DefaultWorkflowInputSchemaBytes bounds the text of the input schemas a WorkflowInputSchemas keeps compiled.
const DefaultWorkflowInputSchemaBytes = 4 << 20

// WorkflowInputSchemas checks trigger inputs against the input schemas of code versions, and keeps each schema
// compiled by the id of its version: compiling one costs far more than a check. The definition of a version never
// changes, but an entry still holds the text it was compiled from, and a schema whose text differs is compiled
// again, so a stale or wrong entry can never check an input. The cache is bounded by the bytes of schema text and
// drops the entries used least. It is safe for concurrent use; a compiled schema is only read by a check.
type WorkflowInputSchemas struct {
	cache *otter.Cache[string, compiledInputSchema]
}

type compiledInputSchema struct {
	text   []byte
	schema *jsonschema.Schema
}

// NewWorkflowInputSchemas returns a cache that keeps at most maxBytes of schema text compiled. maxBytes 0 is
// DefaultWorkflowInputSchemaBytes.
func NewWorkflowInputSchemas(maxBytes uint64) *WorkflowInputSchemas {
	if maxBytes == 0 {
		maxBytes = DefaultWorkflowInputSchemaBytes
	}
	return &WorkflowInputSchemas{cache: otter.Must(&otter.Options[string, compiledInputSchema]{
		MaximumWeight: maxBytes,
		Weigher: func(versionID string, c compiledInputSchema) uint32 {
			return uint32(min(len(versionID)+len(c.text), math.MaxUint32))
		},
	})}
}

// Check checks input against schema, the input schema of version versionID, as CheckWorkflowInput does. A nil
// schema accepts any input. A nil WorkflowInputSchemas compiles the schema on each check.
func (s *WorkflowInputSchemas) Check(versionID string, schema, input json.RawMessage) error {
	if s == nil {
		return CheckWorkflowInput(schema, input)
	}
	if len(schema) == 0 {
		return nil
	}
	if c, ok := s.cache.GetIfPresent(versionID); ok && bytes.Equal(c.text, schema) {
		return validateWorkflowInput(c.schema, input)
	}
	compiled, err := compileWorkflowInputSchema(schema)
	if err != nil {
		return fmt.Errorf("check workflow input: %w", err)
	}
	s.cache.Set(versionID, compiledInputSchema{text: bytes.Clone(schema), schema: compiled})
	return validateWorkflowInput(compiled, input)
}
