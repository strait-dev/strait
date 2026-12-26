package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

const (
	maxJobNameLength  = 255
	maxPayloadSize    = 5 * 1024 * 1024
	maxEndpointURLLen = 2048
)

func validateJobName(name string) error {
	if len(name) > maxJobNameLength {
		return fmt.Errorf("name too long (max %d characters)", maxJobNameLength)
	}
	return nil
}

func validateJobSlug(slug string) error {
	return domain.CheckSlug(slug, domain.MaxJobSlugLength)
}

// requireSlug refuses a new slug for a pipeline, an environment or a job group. An update that
// sends the stored slug back does not check it, so a row with an older slug can still be edited.
func requireSlug(slug string) error {
	if err := domain.CheckSlug(slug, domain.MaxSlugLength); err != nil {
		return fieldRefused(fieldSlug, err)
	}
	return nil
}

// fieldRefused answers a request whose field breaks a rule, with the path of the field first.
func fieldRefused(field string, err error) error {
	return huma.Error400BadRequest(field + ": " + err.Error())
}

func validateEndpointNotEmpty(endpointURL string) error {
	if strings.TrimSpace(endpointURL) == "" {
		return errors.New("endpoint_url is required")
	}
	if len(endpointURL) > maxEndpointURLLen {
		return fmt.Errorf("endpoint_url too long (max %d characters)", maxEndpointURLLen)
	}
	return nil
}

func validatePayloadSize(payload json.RawMessage) error {
	if len(payload) > maxPayloadSize {
		return fmt.Errorf("payload too large (max %d bytes)", maxPayloadSize)
	}
	return nil
}

func validateRunCreationJobID(jobID string) error {
	if strings.TrimSpace(jobID) == "" {
		return errors.New("job_id is required")
	}
	return nil
}
