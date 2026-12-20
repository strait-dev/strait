package domain

import (
	"testing"
)

func FuzzValidatePermissions(f *testing.F) {
	f.Add("jobs:read")
	f.Add("*")
	f.Add("")
	f.Add("unknown:scope")
	f.Add("jobs:read,runs:write")
	f.Add("api-keys:manage")

	f.Fuzz(func(_ *testing.T, s string) {
		// ValidatePermissions should never panic regardless of input.
		_ = ValidatePermissions([]string{s})
	})
}
