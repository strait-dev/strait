package bundle

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// entryContent is a resource with its secrets. It never leaves the server.
type entryContent struct {
	desired any
	// sums are of the whole resource in the project, zero for a CREATE, and in the bundle.
	sums [2 * sha256.Size]byte
}

func contentOf[T any](desired, current *T) (*entryContent, error) {
	content := &entryContent{desired: desired}
	sum, err := contentSum(desired)
	if err != nil {
		return nil, err
	}
	copy(content.sums[sha256.Size:], sum[:])
	if current != nil {
		if sum, err = contentSum(current); err != nil {
			return nil, err
		}
		copy(content.sums[:], sum[:])
	}
	return content, nil
}

// Desired returns the resource an apply of the entry has to leave in the project, in its normal form: defaults
// are filled in, and the stored secret stands where the bundle holds a placeholder for it. A variable whose
// value is RedactedPlaceholder keeps what it has, and one the spec does not name is left alone. It is false for
// another kind and for an entry that never writes, such as a workflow. It may hold a secret.
func Desired[T any](e *DiffEntry) (*T, bool) {
	if e.content == nil {
		return nil, false
	}
	desired, ok := e.content.desired.(*T)
	return desired, ok
}

const (
	checksumDomain = "strait.bundle.diff.v2"
	// entryMarkBytes is what a checksum keeps of each entry, to name the ones that changed.
	entryMarkBytes = 8
)

// Checksum names what a diff would do in one project and the content it was computed from, secrets included.
// It changes when the bundle or one of the resources it names changes, and not when another resource of the
// project does. It is made with a key of the server, because it is shown to a caller who could otherwise try
// values until one gives the same checksum. The values of stored variables are the exception: no read has
// them, so a change of such a value alone does not change it.
func Checksum(key []byte, projectID string, entries []DiffEntry) (string, error) {
	sum, err := checksumBytes(key, projectID, entries)
	if err != nil {
		return "", fmt.Errorf("checksum of bundle diff: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(sum), nil
}

// Stale compares a checksum that a caller sends with the diff as it is now. It is empty when they are the same.
// It holds the index of each entry that changed, or of every entry when the checksum is of another bundle, of
// another project, or is no checksum.
func Stale(key []byte, projectID, checksum string, entries []DiffEntry) ([]int, error) {
	now, err := checksumBytes(key, projectID, entries)
	if err != nil {
		return nil, fmt.Errorf("compare checksum of bundle diff: %w", err)
	}
	seen, err := base64.RawURLEncoding.DecodeString(checksum)
	if err != nil {
		seen = nil // Text that does not decode is the checksum of no diff.
	}
	if hmac.Equal(seen, now) {
		return []int{}, nil
	}
	every := make([]int, len(entries))
	for i := range every {
		every[i] = i
	}
	if len(seen) != len(now) {
		return every, nil
	}
	changed := []int{}
	for i := range entries {
		at := sha256.Size + i*entryMarkBytes
		if !hmac.Equal(seen[at:at+entryMarkBytes], now[at:at+entryMarkBytes]) {
			changed = append(changed, i)
		}
	}
	if len(changed) == 0 {
		return every, nil
	}
	return changed, nil
}

// checksumBytes is a keyed hash of all entries, and then a short one of each.
func checksumBytes(key []byte, projectID string, entries []DiffEntry) ([]byte, error) {
	all := hmac.New(sha256.New, key)
	all.Write([]byte(checksumDomain + "\n" + projectID + "\n"))
	sum := make([]byte, sha256.Size, sha256.Size+len(entries)*entryMarkBytes)
	for i := range entries {
		mark, err := entryMark(key, projectID, &entries[i])
		if err != nil {
			return nil, err
		}
		all.Write(mark)
		sum = append(sum, mark[:entryMarkBytes]...)
	}
	copy(sum, all.Sum(nil))
	return sum, nil
}

func entryMark(key []byte, projectID string, e *DiffEntry) ([]byte, error) {
	encoded, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	mark := hmac.New(sha256.New, key)
	mark.Write([]byte(checksumDomain + ".entry\n" + projectID + "\n"))
	if e.content != nil {
		mark.Write(e.content.sums[:])
	}
	mark.Write(encoded)
	return mark.Sum(nil), nil
}
