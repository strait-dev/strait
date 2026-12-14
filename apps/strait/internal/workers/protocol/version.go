package protocol

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Version is a version of the worker protocol. Adding an optional field keeps it; removing or
// changing one needs a new version.
type Version struct {
	Major, Minor int
}

// maxVersionPartDigits keeps a part far inside an int.
const maxVersionPartDigits = 6

// ErrMalformedVersion means a text is not a version in the form major.minor.
var ErrMalformedVersion = errors.New("protocol version is not major.minor")

// ParseVersion reads the major.minor form, which is the only one: no leading zero, no sign, no
// space, no patch number. The error does not repeat the input, which a worker chose.
func ParseVersion(raw string) (Version, error) {
	majorText, minorText, found := strings.Cut(raw, ".")
	major, majorOK := parseVersionPart(majorText)
	minor, minorOK := parseVersionPart(minorText)
	if !found || !majorOK || !minorOK {
		return Version{}, ErrMalformedVersion
	}
	return Version{Major: major, Minor: minor}, nil
}

func parseVersionPart(raw string) (int, bool) {
	if raw == "" || len(raw) > maxVersionPartDigits || (len(raw) > 1 && raw[0] == '0') {
		return 0, false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	part, err := strconv.Atoi(raw)
	return part, err == nil
}

// String returns the form ParseVersion reads.
func (v Version) String() string { return fmt.Sprintf("%d.%d", v.Major, v.Minor) }

// Compare orders versions from old to new.
func (v Version) Compare(other Version) int {
	return cmp.Or(cmp.Compare(v.Major, other.Major), cmp.Compare(v.Minor, other.Minor))
}

// Support says what a gateway does with a worker's version.
type Support uint8

const (
	// SupportCurrent is the version of the gateway itself.
	SupportCurrent Support = iota + 1
	// SupportPrevious is the release before it: accepted, with a notice to upgrade.
	SupportPrevious
	// SupportUpgradeRequired is any other version older than the gateway's: refused.
	SupportUpgradeRequired
	// SupportServerOlder is a version newer than the gateway's: refused, because the gateway cannot
	// know what it means.
	SupportServerOlder
)

// Accepted reports whether a worker with this answer may register.
func (s Support) Accepted() bool { return s == SupportCurrent || s == SupportPrevious }

var (
	errNoReleases       = errors.New("protocol release list is empty")
	errDuplicateRelease = errors.New("protocol release is listed twice")
)

// Releases is the list of released protocol versions a gateway knows. The newest is the version the
// gateway speaks. The zero value supports nothing; use NewReleases.
type Releases struct {
	// sorted is never empty, from old to new.
	sorted []Version
}

// NewReleases returns the list of the given versions, in any order.
func NewReleases(versions ...Version) (Releases, error) {
	if len(versions) == 0 {
		return Releases{}, errNoReleases
	}
	sorted := slices.SortedFunc(slices.Values(versions), Version.Compare)
	for i := 1; i < len(sorted); i++ {
		if sorted[i] == sorted[i-1] {
			return Releases{}, fmt.Errorf("%w: %s", errDuplicateRelease, sorted[i])
		}
	}
	return Releases{sorted: sorted}, nil
}

// All returns every release, the newest first.
func (r Releases) All() []Version {
	all := slices.Clone(r.sorted)
	slices.Reverse(all)
	return all
}

// Supported returns the versions a gateway accepts, the newest first: the current one and, once
// there is one, the release before it.
func (r Releases) Supported() []Version {
	all := r.All()
	return all[:min(2, len(all))]
}

// Newest returns the version the gateway speaks, which a worker built from this
// code speaks too.
func (r Releases) Newest() Version {
	if len(r.sorted) == 0 {
		return Version{}
	}
	return r.sorted[len(r.sorted)-1]
}

// Support returns what the gateway does with a worker that speaks version v.
func (r Releases) Support(v Version) Support {
	supported := r.Supported()
	switch {
	case len(supported) == 0 || v.Compare(supported[0]) > 0:
		return SupportServerOlder
	case v == supported[0]:
		return SupportCurrent
	case slices.Contains(supported, v):
		return SupportPrevious
	default:
		return SupportUpgradeRequired
	}
}
