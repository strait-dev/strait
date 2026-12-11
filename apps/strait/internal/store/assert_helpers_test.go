package store

import "fmt"

// mustBe returns v as a T. A fake handed another type panics, naming both.
func mustBe[T any](v any) T {
	got, ok := v.(T)
	if !ok {
		panic(fmt.Sprintf("got %T, want %T", v, got))
	}
	return got
}
