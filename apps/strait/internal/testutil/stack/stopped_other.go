//go:build (integration || crash) && !linux

package stack

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

// threadsStopped reports whether process pid is stopped. Without /proc, ps gives
// one state for the whole process.
func threadsStopped(pid int) (bool, error) {
	out, err := exec.CommandContext(context.Background(), "ps", "-o", "state=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // the only argument is a pid
	if err != nil {
		// ps exits 1 when no such process is left.
		if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
			return true, nil
		}
		return false, fmt.Errorf("read the state of %d: %w", pid, err)
	}
	state := strings.TrimSpace(string(out))
	return state == "" || strings.ContainsRune("TZ", rune(state[0])), nil
}
