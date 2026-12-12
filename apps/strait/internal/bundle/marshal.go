package bundle

import (
	"errors"
	"fmt"

	"go.yaml.in/yaml/v4"
)

// MarshalYAML serializes a Bundle to YAML bytes.
func MarshalYAML(b *Bundle) ([]byte, error) {
	data, err := yaml.Marshal(b)
	if err != nil {
		return nil, fmt.Errorf("marshal bundle: %w", err)
	}
	return data, nil
}

// maxBundleYAMLSize is the maximum allowed size for bundle YAML input (1MB).
const maxBundleYAMLSize = 1 << 20

// UnmarshalYAML deserializes YAML bytes into a Bundle.
func UnmarshalYAML(data []byte) (*Bundle, error) {
	if len(data) > maxBundleYAMLSize {
		return nil, fmt.Errorf("bundle YAML exceeds maximum size of %d bytes", maxBundleYAMLSize)
	}
	var b Bundle
	if err := yaml.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("unmarshal bundle: %w", err)
	}
	if b.Version == "" {
		return nil, errors.New("bundle version is required")
	}
	if b.Version != Version {
		return nil, fmt.Errorf("unsupported bundle version %q, expected %q", b.Version, Version)
	}
	return &b, nil
}
