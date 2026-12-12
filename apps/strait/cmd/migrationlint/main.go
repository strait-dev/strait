// Command migrationlint checks the SQL migrations for statements that are dangerous on a live
// database. It exits 1 when it finds anything, so CI fails the change.
package main

import (
	"flag"
	"os"

	"strait/internal/migrationlint"
)

func main() {
	dir := flag.String("dir", "migrations", "folder that holds the NNNNNN_name.up.sql and .down.sql files")
	cutoff := flag.Int("cutoff", migrationlint.BaselineCutoff, "report findings only for migrations numbered above this")
	flag.Parse()
	os.Exit(migrationlint.Run(os.Stdout, *dir, *cutoff))
}
