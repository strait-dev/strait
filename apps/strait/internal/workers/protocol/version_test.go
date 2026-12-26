package protocol

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func releases(t *testing.T, versions ...string) Releases {
	t.Helper()
	parsed := make([]Version, len(versions))
	for i, text := range versions {
		version, err := ParseVersion(text)
		require.NoError(t, err)
		parsed[i] = version
	}
	list, err := NewReleases(parsed...)
	require.NoError(t, err)
	return list
}

func TestParseVersion(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-008 major.minor is read as pinned and printed back", func(t *testing.T) {
		t.Parallel()
		for text, want := range map[string]Version{
			"1.0": {Major: 1}, "0.1": {Minor: 1}, "1.10": {Major: 1, Minor: 10}, "12.345": {Major: 12, Minor: 345},
		} {
			got, err := ParseVersion(text)
			require.NoError(t, err, text)
			assert.Equal(t, want, got)
			assert.Equal(t, text, got.String())
		}
	})

	t.Run("PROTO-008 a missing or malformed version is refused and not repeated in the error", func(t *testing.T) {
		t.Parallel()
		for _, text := range []string{
			"", ".", "1", "1.", ".1", "1.0.0", "v1.0", " 1.0", "1.0 ", "1.0\n", "01.0", "1.00", "+1.0", "-1.0", "1.-0",
			"1.0-beta", "1,0", "1.x", "١.0", "1.０", "9999999.0", "1.9999999", strings.Repeat("9", 1<<16) + ".0",
		} {
			_, err := ParseVersion(text)
			require.ErrorIs(t, err, ErrMalformedVersion, "%.20q", text)
			assert.Equal(t, ErrMalformedVersion.Error(), err.Error())
		}
	})
}

func FuzzParseVersion(f *testing.F) {
	for _, text := range []string{"1.0", "01.0", "1.0.0", "", "999999.999999", "1.\x00"} {
		f.Add(text)
	}
	f.Fuzz(func(t *testing.T, text string) {
		version, err := ParseVersion(text)
		if err != nil {
			return
		}
		// One version has one spelling.
		assert.Equal(t, text, version.String())
	})
}

func TestReleasesSupport(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-009 a server at 1.7 supports 1.7 and 1.6 of the releases 1.4 to 1.7", func(t *testing.T) {
		t.Parallel()
		list := releases(t, "1.6", "1.4", "1.7", "1.5")
		assert.Equal(t, []Version{{1, 7}, {1, 6}}, list.Supported())
		assert.Equal(t, []Version{{1, 7}, {1, 6}, {1, 5}, {1, 4}}, list.All())
		assert.Equal(t, Version{1, 7}, list.Newest())
		for text, want := range map[string]Support{
			"1.7": SupportCurrent,
			"1.6": SupportPrevious,
			"1.5": SupportUpgradeRequired,
			"1.4": SupportUpgradeRequired,
			"0.9": SupportUpgradeRequired,
			"1.8": SupportServerOlder,
			"2.0": SupportServerOlder,
		} {
			version, err := ParseVersion(text)
			require.NoError(t, err)
			got := list.Support(version)
			assert.Equal(t, want, got, text)
			assert.Equal(t, want == SupportCurrent || want == SupportPrevious, got.Accepted(), text)
		}
	})

	t.Run("PROTO-009 minors are numbers, so 1.10 is newer than 1.9", func(t *testing.T) {
		t.Parallel()
		list := releases(t, "1.10", "1.9", "1.8")
		assert.Equal(t, SupportCurrent, list.Support(Version{1, 10}))
		assert.Equal(t, SupportPrevious, list.Support(Version{1, 9}))
		assert.Equal(t, SupportUpgradeRequired, list.Support(Version{1, 8}))
	})

	t.Run("PROTO-009 the previous release counts across a major and over a number never released", func(t *testing.T) {
		t.Parallel()
		list := releases(t, "1.4", "1.7", "2.0")
		assert.Equal(t, SupportPrevious, list.Support(Version{1, 7}))
		assert.Equal(t, SupportUpgradeRequired, list.Support(Version{1, 8}), "1.8 was never released")
		assert.Equal(t, SupportUpgradeRequired, list.Support(Version{1, 4}))
	})

	t.Run("PROTO-009 the first release has no previous one, and an empty list supports nothing", func(t *testing.T) {
		t.Parallel()
		list := releases(t, "1.0")
		assert.Equal(t, []Version{{1, 0}}, list.Supported())
		assert.Equal(t, SupportUpgradeRequired, list.Support(Version{0, 9}))
		assert.False(t, Releases{}.Support(Version{1, 0}).Accepted())
		assert.Equal(t, Version{}, Releases{}.Newest())
	})

	t.Run("PROTO-009 an empty list and a release listed twice are refused", func(t *testing.T) {
		t.Parallel()
		_, err := NewReleases()
		require.ErrorIs(t, err, errNoReleases)
		_, err = NewReleases(Version{1, 0}, Version{1, 1}, Version{1, 0})
		require.ErrorIs(t, err, errDuplicateRelease)
	})
}

func TestReleaseList(t *testing.T) {
	t.Parallel()

	t.Run("PROTO-008 the server is built with one release list", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, SupportCurrent, Current().Protocol.Support(Version{1, 0}))
	})

	t.Run("PROTO-013 an SDK release names a released protocol version", func(t *testing.T) {
		t.Parallel()
		list, err := ParseReleaseList([]byte(`{"protocol":["1.0","1.1"],"sdks":[{"sdk":"@example/sdk","version":"2.3.0","protocol":"1.0"}]}`))
		require.NoError(t, err)
		assert.Equal(t, []SDKRelease{{SDK: "@example/sdk", Version: "2.3.0", Protocol: Version{1, 0}}}, list.SDKs)

		for name, raw := range map[string]string{
			"unreleased version": `{"protocol":["1.0"],"sdks":[{"sdk":"a","version":"1","protocol":"1.1"}]}`,
			"malformed version":  `{"protocol":["1.0"],"sdks":[{"sdk":"a","version":"1","protocol":"1"}]}`,
			"no sdk name":        `{"protocol":["1.0"],"sdks":[{"version":"1","protocol":"1.0"}]}`,
			"no sdk version":     `{"protocol":["1.0"],"sdks":[{"sdk":"a","protocol":"1.0"}]}`,
			"no releases":        `{"protocol":[],"sdks":[]}`,
			"malformed release":  `{"protocol":["1.0.0"]}`,
			"repeated release":   `{"protocol":["1.0","1.0"]}`,
			"unknown field":      `{"protocol":["1.0"],"sdk":[]}`,
			"trailing data":      `{"protocol":["1.0"]} {}`,
			"not json":           `1.0`,
		} {
			_, err := ParseReleaseList([]byte(raw))
			require.Error(t, err, name)
			assert.Panics(t, func() { mustReleaseList([]byte(raw)) }, name)
		}
	})
}
