package gostmtlint

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestTOOL192_WaitGroupForms proves that every way to declare a WaitGroup is read.
func TestTOOL192_WaitGroupForms(t *testing.T) {
	t.Parallel()

	for name, body := range map[string]string{
		"a short declaration":         "package a\n\nimport \"sync\"\n\nfunc f() {\n\twg := sync.WaitGroup{}\n\twg.Go(f)\n}\n",
		"a pointer literal":           "package a\n\nimport \"sync\"\n\nfunc f() {\n\twg := &sync.WaitGroup{}\n\twg.Go(f)\n}\n",
		"new":                         "package a\n\nimport \"sync\"\n\nfunc f() {\n\twg := new(sync.WaitGroup)\n\twg.Go(f)\n}\n",
		"a var with a value":          "package a\n\nimport \"sync\"\n\nvar wg = sync.WaitGroup{}\n\nfunc f() { wg.Go(f) }\n",
		"an embedded WaitGroup":       "package a\n\nimport \"sync\"\n\ntype s struct{ sync.WaitGroup }\n\nfunc (x *s) f() { x.Go(x.f) }\n",
		"another import name":         "package a\n\nimport std \"sync\"\n\nfunc f() {\n\tvar wg std.WaitGroup\n\twg.Go(f)\n}\n",
		"a field set by name":         "package a\n\nimport \"sync\"\n\nfunc f(x struct{ wg any }) {\n\tx.wg = &sync.WaitGroup{}\n\tx.wg.Go(f)\n}\n",
		"the embedded field by name":  "package a\n\nimport \"sync\"\n\ntype s struct{ *sync.WaitGroup }\n\nfunc (x s) f() { x.WaitGroup.Go(x.f) }\n",
		"embedded at second hand":     "package a\n\nimport \"sync\"\n\ntype s struct{ inner }\n\ntype inner struct{ sync.WaitGroup }\n\nfunc (x *s) f() { x.Go(x.f) }\n",
		"an alias of the type":        "package a\n\nimport \"sync\"\n\ntype group = sync.WaitGroup\n\nfunc f(wg *group) { wg.Go(nil) }\n",
		"an import without a name":    "package a\n\nimport . \"sync\"\n\nfunc f() {\n\tvar wg WaitGroup\n\twg.Go(f)\n}\n",
		"the method passed as a func": "package a\n\nimport \"sync\"\n\nfunc f(start func(func(func()))) {\n\tvar wg sync.WaitGroup\n\tstart(wg.Go)\n}\n",
		"a group with no name":        "package a\n\nimport \"sync\"\n\nfunc f() { new(sync.WaitGroup).Go(f) }\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Len(t, checkTree(t, map[string]string{"internal/a/a.go": body}), 1)
		})
	}
}

// TestTOOL290_OtherGroupsAreNotFindings proves that the lint reads the type and not the method name.
func TestTOOL290_OtherGroupsAreNotFindings(t *testing.T) {
	t.Parallel()

	for name, body := range map[string]string{
		"a tick scope":                         "package a\n\nimport \"github.com/leonardomso/tick\"\n\nfunc f() {\n\tscope := &tick.Scope{}\n\tscope.Go(nil)\n}\n",
		"another package with a WaitGroup":     "package a\n\nimport \"example.com/sync\"\n\nfunc f() {\n\twg := sync.WaitGroup{}\n\twg.Go(f)\n}\n",
		"a WaitGroup that is only waited for":  "package a\n\nimport \"sync\"\n\nfunc f() {\n\twg := sync.WaitGroup{}\n\twg.Wait()\n}\n",
		"a struct that has a WaitGroup inside": "package a\n\nimport \"sync\"\n\ntype s struct{ wg sync.WaitGroup }\n\nfunc (x *s) f() { x.Go() }\n\nfunc (x *s) Go() {}\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Empty(t, checkTree(t, map[string]string{"internal/a/a.go": body}))
		})
	}
}
