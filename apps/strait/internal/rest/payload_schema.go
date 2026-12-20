package rest

import (
	"encoding/json"

	"strait/internal/domain"
)

const maxSchemaDepth = domain.JSONSchemaMaxDepth

func validatePayloadAgainstSchema(payload, schema json.RawMessage) error {
	return domain.ValidateJSONSchema(payload, schema)
}
