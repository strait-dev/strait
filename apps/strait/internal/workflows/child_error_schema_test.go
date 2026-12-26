package workflows

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// WFL-091: a client checks the journal it is sent and refuses the whole call when an error in it does not fit the
// protocol, so the parent of a failed child would never run again.
func TestInvoke_WFL091_TheErrorOfAChildFitsTheProtocol(t *testing.T) {
	t.Parallel()
	const at = protocolSchemaURL + "definitions.json"
	raw, err := os.ReadFile(filepath.Join("..", "..", "protocol", "workflow", "v1", "schemas", "definitions.json"))
	require.NoError(t, err)
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	require.NoError(t, err)
	compiler := jsonschema.NewCompiler()
	require.NoError(t, compiler.AddResource(at, doc))
	schema, err := compiler.Compile(at + "#/$defs/stepError")
	require.NoError(t, err)

	declared := &domain.DeclaredError{Type: "out_of_stock", Message: "none left", Data: json.RawMessage(`{"sku":7}`)}
	for _, state := range []domain.RunStateName{
		domain.RunStateFailed, domain.RunStateDeadLetter, domain.RunStateTimedOut, domain.RunStateCanceled, domain.RunStateExpired,
	} {
		for name, failure := range map[string]*StepError{
			"typed": ChildStepError(state, declared, ""), "not typed": ChildStepError(state, nil, "boom"),
		} {
			body, err := json.Marshal(failure)
			require.NoError(t, err)
			sent, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
			require.NoError(t, err)
			assert.NoError(t, schema.Validate(sent), "%s %s: %s", state, name, body)
		}
	}
}
