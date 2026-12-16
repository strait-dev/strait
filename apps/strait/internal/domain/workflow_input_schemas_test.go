package domain

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// orderInputSchema is an input schema of the size a workflow declares: an object with a few typed and bounded
// fields, one nested.
var orderInputSchema = json.RawMessage(`{"type":"object","required":["order_id","total","items"],
"additionalProperties":false,"properties":{
"order_id":{"type":"string","pattern":"^ord_[a-z0-9]+$","maxLength":64},
"total":{"type":"number","minimum":0},
"currency":{"type":"string","enum":["usd","eur","gbp"]},
"items":{"type":"array","minItems":1,"maxItems":100,"items":{"type":"object","required":["sku","qty"],
"properties":{"sku":{"type":"string"},"qty":{"type":"integer","minimum":1}}}},
"note":{"type":["string","null"],"maxLength":500}}}`)

var orderInput = json.RawMessage(`{"order_id":"ord_42","total":19.5,"currency":"eur","items":[{"sku":"a","qty":2},{"sku":"b","qty":1}],"note":null}`)

// A kept schema checks as a schema compiled for the check does, and an entry whose text is not the schema's is
// never used: the schema is compiled again.
func TestWorkflowInputSchemasCheckAsCompiledOnce(t *testing.T) {
	t.Parallel()
	schemas := NewWorkflowInputSchemas(0)
	inputs := []json.RawMessage{orderInput, json.RawMessage(`{"order_id":"x"}`), nil, json.RawMessage(`[]`)}
	for range 2 {
		for _, input := range inputs {
			assert.Equal(t, CheckWorkflowInput(orderInputSchema, input), schemas.Check("v1", orderInputSchema, input), "%s", input)
		}
	}
	require.NoError(t, schemas.Check("v1", nil, json.RawMessage(`[1]`)), "no schema takes any input")

	other := json.RawMessage(`{"type":"array"}`)
	require.NoError(t, schemas.Check("v1", other, json.RawMessage(`[]`)), "another text under the same id is compiled again")
	require.ErrorIs(t, schemas.Check("v1", other, orderInput), ErrWorkflowInputInvalid)
	require.NoError(t, schemas.Check("v1", orderInputSchema, orderInput))

	var none *WorkflowInputSchemas
	require.NoError(t, none.Check("v1", orderInputSchema, orderInput), "a nil cache compiles each time")
	require.ErrorIs(t, none.Check("v1", orderInputSchema, nil), ErrWorkflowInputInvalid)
}

// The cache keeps no more schema text than its bound, and still checks every version.
func TestWorkflowInputSchemasStayWithinTheirBytes(t *testing.T) {
	t.Parallel()
	schemas := NewWorkflowInputSchemas(uint64(4 * len(orderInputSchema)))
	for i := range 50 {
		require.NoError(t, schemas.Check(fmt.Sprintf("v%d", i), orderInputSchema, orderInput))
	}
	schemas.cache.CleanUp()
	assert.LessOrEqual(t, schemas.cache.WeightedSize(), uint64(4*len(orderInputSchema)))
}

// Checks of many triggers at once share the kept schemas.
func TestWorkflowInputSchemasCheckConcurrently(t *testing.T) {
	t.Parallel()
	schemas := NewWorkflowInputSchemas(0)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 50 {
				version := fmt.Sprintf("v%d", (i+j)%3)
				assert.NoError(t, schemas.Check(version, orderInputSchema, orderInput)) //nolint:testifylint // require stops only this goroutine
				assert.ErrorIs(t, schemas.Check(version, orderInputSchema, json.RawMessage(`{}`)), ErrWorkflowInputInvalid)
			}
		})
	}
	wg.Wait()
}

// BenchmarkCheckWorkflowInput is the input check of one trigger: the schema compiled for each check, as the
// trigger did, and kept compiled by version.
func BenchmarkCheckWorkflowInput(b *testing.B) {
	b.Run("compile_each", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := CheckWorkflowInput(orderInputSchema, orderInput); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("kept", func(b *testing.B) {
		schemas := NewWorkflowInputSchemas(0)
		b.ReportAllocs()
		for b.Loop() {
			if err := schemas.Check("v1", orderInputSchema, orderInput); err != nil {
				b.Fatal(err)
			}
		}
	})
}
