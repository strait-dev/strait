package testutil

import (
	"io/fs"
	"strconv"
	"strings"
	"testing"

	"strait/migrations"
)

// MigrationNamed returns the version and the stem, such as 000004_runs, of the embedded migration with this name. A test
// of one migration finds it by name, so it holds when the migration gets another number.
func MigrationNamed(tb testing.TB, name string) (version uint, stem string) {
	tb.Helper()
	found, err := fs.Glob(migrations.FS, "*_"+name+".up.sql")
	if err != nil {
		tb.Fatalf("find migration %s: %v", name, err)
	}
	for _, file := range found {
		number, rest, _ := strings.Cut(strings.TrimSuffix(file, ".up.sql"), "_")
		if rest != name {
			continue
		}
		parsed, err := strconv.ParseUint(number, 10, 32)
		if err != nil {
			tb.Fatalf("version of migration %s: %v", file, err)
		}
		return uint(parsed), number + "_" + name
	}
	tb.Fatalf("no migration is named %s", name)
	return 0, ""
}

// MigrationSQL returns the up or the down file of the embedded migration with this name; direction is "up" or "down".
func MigrationSQL(tb testing.TB, name, direction string) string {
	tb.Helper()
	_, stem := MigrationNamed(tb, name)
	sql, err := fs.ReadFile(migrations.FS, stem+"."+direction+".sql")
	if err != nil {
		tb.Fatalf("read migration %s: %v", stem, err)
	}
	return string(sql)
}
