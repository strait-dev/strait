package workflowclient

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const stepKeyVersion = "strait.workflow.step-key.v1"

// stepID names a step of a run: where it is in the parallel parts, its name, and how many steps of
// that name came before it in the same branch.
type stepID struct {
	branch  string
	name    string
	counter int
}

// Key returns the key of a step: 32 hex digits, the same in every client and in Strait.
func Key(branch, name string, counter int) string {
	return stepID{branch: branch, name: name, counter: counter}.key()
}

func (id stepID) key() string {
	sum := sha256.Sum256(id.hashed())
	return hex.EncodeToString(sum[:16])
}

// hashed is each part with its length in front, so no two steps have the same bytes.
func (id stepID) hashed() []byte {
	counter := strconv.Itoa(id.counter)
	parts := [...]string{stepKeyVersion, id.branch, id.name, counter}
	size := 0
	for _, part := range parts {
		size += 8 + len(part)
	}
	out := make([]byte, 0, size)
	for _, part := range parts {
		out = binary.BigEndian.AppendUint64(out, uint64(len(part)))
		out = append(out, part...)
	}
	return out
}

// groupPath is the start of the branch paths of a group, up to the label.
func (id stepID) groupPath() string {
	path := escapePath(id.name) + ":" + strconv.Itoa(id.counter) + ":"
	if id.branch == "" {
		return path
	}
	return id.branch + "/" + path
}

//nolint:gochecknoglobals // a constant in all but name
var pathEscaper = strings.NewReplacer("%", "%25", "/", "%2F", ":", "%3A")

func escapePath(part string) string { return pathEscaper.Replace(part) }

// validName reports whether a step, a label or a slug may have this name. It is compared byte for
// byte: two ways to write one letter are two names.
func validName(name string) bool { return validText(name, maxNameRunes) }

func validText(text string, most int) bool {
	return text != "" && utf8.ValidString(text) && utf8.RuneCountInString(text) <= most &&
		!strings.ContainsFunc(text, unicode.IsControl)
}
