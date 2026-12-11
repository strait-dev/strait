package domain_test

import (
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
)

func TestSubscribedTo(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		types []string
		want  bool
	}{
		"the type by name":                 {types: []string{"slo.budget_warning"}, want: true},
		"the type among others":            {types: []string{"run.failed", "slo.budget_warning"}, want: true},
		"every type":                       {types: []string{"*"}, want: true},
		"every type beside a named one":    {types: []string{"run.failed", "*"}, want: true},
		"another type":                     {types: []string{"run.failed"}},
		"a prefix is not a wildcard":       {types: []string{"slo.*"}},
		"an empty entry":                   {types: []string{""}},
		"no types":                         {types: []string{}},
		"nil types":                        {},
		"the type with different casing":   {types: []string{"SLO.budget_warning"}},
		"the type with surrounding spaces": {types: []string{" slo.budget_warning "}},
	} {
		t.Run("DOM-102 "+name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, domain.SubscribedTo(tc.types, "slo.budget_warning"))
		})
	}
}
