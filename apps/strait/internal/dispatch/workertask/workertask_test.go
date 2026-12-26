package workertask

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestResult(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		in        Result
		succeeded bool
		message   string
	}{
		"success":                           {in: Result{Status: StatusSuccess}, succeeded: true},
		"explicit error wins":               {in: Result{Status: "failed", Error: "boom"}, message: "boom"},
		"empty status is malformed":         {message: "worker returned malformed or empty result"},
		"a permanent failure needs no text": {in: Result{Status: StatusRefused}, message: "the worker said that a retry cannot help, without an error message"},
		"a status with no error is named":   {in: Result{Status: "cancelled"}, message: `worker reported terminal status "cancelled" without error message`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.succeeded, tc.in.Succeeded())
			if !tc.succeeded {
				assert.Equal(t, tc.message, tc.in.FailureMessage())
			}
		})
	}
}
