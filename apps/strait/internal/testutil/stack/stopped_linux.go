//go:build integration || crash

package stack

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// threadsStopped reports whether no thread of process pid can run code: each one
// is stopped, or has exited.
func threadsStopped(pid int) (bool, error) {
	dir := "/proc/" + strconv.Itoa(pid) + "/task"
	threads, err := os.ReadDir(dir)
	if err != nil {
		if gone(err) {
			return true, nil
		}
		return false, fmt.Errorf("list the threads of %d: %w", pid, err)
	}
	for _, thread := range threads {
		stat, err := os.ReadFile(dir + "/" + thread.Name() + "/stat")
		if err != nil {
			if gone(err) {
				continue
			}
			return false, fmt.Errorf("read the state of thread %s: %w", thread.Name(), err)
		}
		// The state follows the command name, which may itself hold spaces and
		// parentheses.
		rest := stat[bytes.LastIndexByte(stat, ')')+1:]
		state := bytes.TrimSpace(rest)
		if len(state) == 0 || strings.IndexByte("TtZXx", state[0]) < 0 {
			return false, nil
		}
	}
	return true, nil
}

// gone reports that a /proc entry disappeared because its thread exited.
func gone(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}
