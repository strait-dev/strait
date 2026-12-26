package httputil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGuardConstructors(t *testing.T) {
	t.Parallel()

	t.Run("the zero Guard, Strict, and Allowing a nil list refuse private destinations alike", func(t *testing.T) {
		t.Parallel()

		for name, g := range map[string]Guard{"zero": {}, "strict": Strict(), "nil list": Allowing(nil), "off": AllowPrivate(false)} {
			require.Error(t, g.Validate(context.Background(), "http://10.1.2.3/hook"), name)
			rec := &dialRecorder{}
			_, err := safeDialContext(g.allow, rec.dial)(context.Background(), "tcp", "127.0.0.1:80")
			require.Error(t, err, name)
			assert.Empty(t, rec.addrs(), name)
		}
	})

	t.Run("AllowPrivate(true) dials a private address as given", func(t *testing.T) {
		t.Parallel()

		rec := &dialRecorder{}
		_, err := safeDialContext(AllowPrivate(true).allow, rec.dial)(context.Background(), "tcp", "10.1.2.3:80")
		require.EqualError(t, err, "recorded dial")
		assert.Equal(t, []string{"10.1.2.3:80"}, rec.addrs())
		assert.False(t, allowAllPrivate.IsEmpty())
	})

	t.Run("Allowing keeps the list and nothing else", func(t *testing.T) {
		t.Parallel()

		g := Allowing(mustAllowlist(t, "10.20.0.0/16"))
		require.NoError(t, g.Validate(context.Background(), "http://10.20.1.1/hook"))
		require.Error(t, g.Validate(context.Background(), "http://10.21.1.1/hook"))
		require.Error(t, Strict().Validate(context.Background(), "http://10.20.1.1/hook"))
	})
}

func TestPermittedResolvedIPsReportsTheList(t *testing.T) {
	t.Parallel()

	allow := mustAllowlist(t, "10.20.0.0/16")

	t.Run("a public walk does not use the list", func(t *testing.T) {
		t.Parallel()

		ips, viaList, err := permittedResolvedIPs([]string{"93.184.216.34"}, allow, false)
		require.NoError(t, err)
		assert.Equal(t, "93.184.216.34", ips[0].String())
		assert.False(t, viaList)
	})

	t.Run("EVT-280 a public answer beside a listed one is not admitted by the list alone", func(t *testing.T) {
		t.Parallel()

		ips, onlyList, err := permittedResolvedIPs([]string{"93.184.216.34", "10.20.4.5"}, allow, false)
		require.NoError(t, err)
		assert.Equal(t, "93.184.216.34", ips[0].String(), "the first usable answer is the one to dial")
		assert.False(t, onlyList)
	})

	t.Run("EVT-280 listed private answers alone are admitted by the list", func(t *testing.T) {
		t.Parallel()

		ips, onlyList, err := permittedResolvedIPs([]string{"10.20.4.5", "10.20.4.6"}, allow, false)
		require.NoError(t, err)
		assert.Equal(t, "10.20.4.5", ips[0].String())
		assert.True(t, onlyList)
	})

	t.Run("an unlisted private answer refuses the walk", func(t *testing.T) {
		t.Parallel()

		_, viaList, err := permittedResolvedIPs([]string{"10.20.4.5", "10.99.0.1"}, allow, false)
		require.ErrorIs(t, err, errResolvedPrivate)
		assert.False(t, viaList)
	})
}
