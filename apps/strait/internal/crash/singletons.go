//go:build crash

package crash

import (
	"fmt"

	"strait/internal/scheduler"
)

// singletonLock returns the advisory lock key of the singleton with this name.
func singletonLock(name string) int64 {
	for _, s := range scheduler.Singletons() {
		if s.Name == name {
			return s.LockID
		}
	}
	panic(fmt.Sprintf("crash harness: no singleton is named %q", name))
}
