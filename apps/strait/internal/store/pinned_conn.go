package store

import "context"

// AcquireConn takes one connection of db's pool for statements that must not run
// on a caller's transaction, and returns it as a DBTX with the function that gives
// it back. It reports false when db has no pool to take a connection from; the
// caller then uses db itself.
func AcquireConn(ctx context.Context, db DBTX) (conn DBTX, release func(), ok bool, err error) {
	acquirer, ok := advisoryConnAcquirer(db)
	if !ok {
		return nil, nil, false, nil
	}
	pinned, err := acquirer.Acquire(ctx)
	if err != nil {
		return nil, nil, true, err
	}
	return pinned, pinned.Release, true, nil
}
