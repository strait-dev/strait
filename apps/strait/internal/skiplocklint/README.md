# skiplocklint

The lint that keeps new queues off `SELECT ... FOR UPDATE SKIP LOCKED`. Ready work goes
through PgQue's snapshot batches, which take no per-row locks and leave no dead tuples, so
the clause is allowed only where `allowlist.txt` still records it. Nothing imports this
package; its test runs in `go test ./...`.

## Interface

- `Scan(root) ([]Use, error)`: every use in the SQL files and Go string literals under
  `root`.
- `ParseAllowList(r) ([]Entry, error)`: lines of `file count owner reason`.
- `Check(uses, allow) []Problem`: files over their count, and entries over what their file
  holds.
- `CheckTree(root) ([]Problem, error)`: the three above on one tree.

## Hides

How comments are removed from SQL, and how Go literals and constants joined with `+` or by
`Sprintf` are read as one string.

## Seams

None.

## Edges

Imports only the standard library (tests add testify). Nothing imports it.

## Data

None. It reads `.sql` and `.go` files and `allowlist.txt`.

## How it works

1. `Scan` walks the module. It skips test files, `testdata`, the archived
   `migrations/v1`, and the vendored PgQue SQL.
2. SQL comments are blanked (quoted text stays, because dynamic SQL runs it), then the
   clause is matched in any case across any white space.
3. In Go code the value of a constant or a package-level variable takes the place of its name, and the
   arguments of a `Sprintf` take the place of their verbs. A clause that lies in one constant counts
   once, where the constant is declared.
4. `Check` compares the count per file with the allow-list.

## Invariants and gotchas

- A file must hold exactly the number of uses its entry allows, so removing a use also
  means lowering the entry.
- The list only shrinks: the test caps the total of each owner.
- A Go string that only mentions the clause, such as a metric description, counts.
- A clause assembled at run time from local variables, or with a `strings.Builder`, is not seen.

## Testing

Unit tests on fixture trees, and one test that runs the lint on this repository. It has no
coverage matrix rows of its own.

## Changing it

When PgQue is vendored under a new file name, add that name to `vendored` in `lint.go`.
