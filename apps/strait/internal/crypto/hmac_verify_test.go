package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testV1Header(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

func testUnix(t time.Time) string { return strconv.FormatInt(t.Unix(), 10) }

func TestVerifyWebhookSignature(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_800_000_000, 0)
	secret := []byte("whsec_test")
	body := []byte(`{"event":"run.completed"}`)
	ts := testUnix(now)
	good := testV1Header(secret, ts, body)

	t.Run("CRY-011 a fresh correct signature verifies", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(time.Second)))
	})

	t.Run("CRY-008 the signature covers the bytes sent, not a re-serialized object", func(t *testing.T) {
		t.Parallel()
		spaced := []byte(`{ "event" : "run.completed" }`)
		compact := []byte(`{"event":"run.completed"}`)
		sig := testV1Header(secret, ts, spaced)

		require.NoError(t, VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, spaced, sig, now))
		err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, compact, sig, now)
		require.ErrorIs(t, err, ErrBadSignature, "same JSON value with different bytes must not verify")
	})

	t.Run("CRY-012 wrong secret, changed body and changed timestamp return the same error", func(t *testing.T) {
		t.Parallel()
		wrongSecret := VerifyWebhookSignature(SigningSecrets{Current: NewSecret([]byte("other"))}, ts, body, good, now)
		changedBody := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, []byte(`{"event":"x"}`), good, now)
		freshOtherTS := testUnix(now.Add(5 * time.Second))
		changedTimestamp := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, freshOtherTS, body, good, now)

		for name, err := range map[string]error{"secret": wrongSecret, "body": changedBody, "timestamp": changedTimestamp} {
			require.ErrorIs(t, err, ErrBadSignature, name)
		}
		assert.Equal(t, wrongSecret, changedBody)
		assert.Equal(t, wrongSecret, changedTimestamp)
	})

	t.Run("CRY-013 accepted at the tolerance and rejected one second past it", func(t *testing.T) {
		t.Parallel()
		tol := WebhookTimestampTolerance
		require.Equal(t, 300*time.Second, tol)
		require.NoError(t, VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(tol)))
		err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(tol+time.Second))
		require.ErrorIs(t, err, ErrStale)
		// The same bound holds for a timestamp in the future.
		require.NoError(t, VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(-tol)))
		err = VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(-tol-time.Second))
		require.ErrorIs(t, err, ErrStale)
	})

	t.Run("CRY-014 zero, negative and extreme timestamps are stale or malformed, never accepted", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{"0", "-1", strconv.FormatInt(1<<63-1, 10), strconv.FormatInt(-1<<63, 10)} {
			sig := testV1Header(secret, raw, body)
			err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, raw, body, sig, now)
			require.ErrorIs(t, err, ErrStale, raw)
		}
		// A value that does not fit int64 or is not decimal is malformed.
		for _, raw := range []string{"99999999999999999999", "1.5e9", "abc", " 1800000000", "0x10"} {
			sig := testV1Header(secret, raw, body)
			err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, raw, body, sig, now)
			require.ErrorIs(t, err, ErrMalformedHeader, raw)
		}
	})

	t.Run("CRY-015 a valid request replayed inside the tolerance still verifies", func(t *testing.T) {
		t.Parallel()
		// A signature cannot know it was used before. Receivers deduplicate on the
		// delivery id header or the idempotency key; verify only bounds the age.
		s := SigningSecrets{Current: NewSecret(secret)}
		require.NoError(t, VerifyWebhookSignature(s, ts, body, good, now.Add(time.Second)))
		require.NoError(t, VerifyWebhookSignature(s, ts, body, good, now.Add(2*time.Second)))
		require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, good, now.Add(WebhookTimestampTolerance+time.Second)), ErrStale)
	})

	t.Run("CRY-016 a missing header has its own error and malformed forms are rejected", func(t *testing.T) {
		t.Parallel()
		s := SigningSecrets{Current: NewSecret(secret)}
		require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, "", now), ErrMissingHeader)
		require.ErrorIs(t, VerifyWebhookSignature(s, "", body, good, now), ErrMissingHeader)
		hexPart := strings.TrimPrefix(good, "v1=")
		for name, header := range map[string]string{
			"no prefix":  hexPart,
			"short":      "v1=" + hexPart[:62],
			"long":       "v1=" + hexPart + "00",
			"non hex":    "v1=" + strings.Repeat("z", 64),
			"empty body": "v1=",
		} {
			require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, header, now), ErrMalformedHeader, name)
		}
	})

	t.Run("CRY-017 upper-case hex and unknown version prefixes are rejected", func(t *testing.T) {
		t.Parallel()
		s := SigningSecrets{Current: NewSecret(secret)}
		hexPart := strings.TrimPrefix(good, "v1=")
		require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, "v1="+strings.ToUpper(hexPart), now), ErrMalformedHeader,
			"the scheme is lower-case hex only")
		for _, prefix := range []string{"v2=", "sha1=", "sha256=", "V1="} {
			require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, prefix+hexPart, now), ErrMalformedHeader, prefix)
		}
	})

	t.Run("CRY-018 the previous secret verifies until its window ends", func(t *testing.T) {
		t.Parallel()
		oldSecret := []byte("whsec_old")
		sig := testV1Header(oldSecret, ts, body)
		windowEnd := now.Add(24 * time.Hour)
		both := SigningSecrets{Current: NewSecret(secret), Previous: NewSecret(oldSecret), PreviousValidUntil: windowEnd}

		require.NoError(t, VerifyWebhookSignature(both, ts, body, good, now), "current secret")
		require.NoError(t, VerifyWebhookSignature(both, ts, body, sig, now), "previous secret inside the window")

		// Past the window the previous secret is rejected even when the signature is fresh.
		lateTS := testUnix(windowEnd)
		lateSig := testV1Header(oldSecret, lateTS, body)
		err := VerifyWebhookSignature(both, lateTS, body, lateSig, windowEnd)
		require.ErrorIs(t, err, ErrBadSignature, "the window is half open: valid before PreviousValidUntil only")
		lateOK := windowEnd.Add(-time.Second)
		okTS := testUnix(lateOK)
		require.NoError(t, VerifyWebhookSignature(both, okTS, body, testV1Header(oldSecret, okTS, body), lateOK))

		// No window set means no previous secret is accepted.
		noWindow := SigningSecrets{Current: NewSecret(secret), Previous: NewSecret(oldSecret)}
		require.ErrorIs(t, VerifyWebhookSignature(noWindow, ts, body, sig, now), ErrBadSignature)
	})

	t.Run("CRY-020 an empty secret never verifies, even a signature made with an empty secret", func(t *testing.T) {
		t.Parallel()
		forged := testV1Header(nil, ts, body)
		for name, s := range map[string]SigningSecrets{
			"nil":           {},
			"empty":         {Current: NewSecret([]byte{})},
			"previous only": {Previous: NewSecret([]byte("x")), PreviousValidUntil: now.Add(time.Hour)},
		} {
			require.ErrorIs(t, VerifyWebhookSignature(s, ts, body, forged, now), ErrMissingSecret, name)
		}
	})
}

func TestWebhookTypedErrors(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_800_000_000, 0)
	secret := []byte("s")
	ts := testUnix(now)
	body := []byte("b")
	good := testV1Header(secret, ts, body)

	cases := map[string]struct {
		err  error
		want error
	}{
		"MissingSecret":   {VerifyWebhookSignature(SigningSecrets{}, ts, body, good, now), ErrMissingSecret},
		"MissingHeader":   {VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, "", now), ErrMissingHeader},
		"MalformedHeader": {VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, "v1=zz", now), ErrMalformedHeader},
		"Stale":           {VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, body, good, now.Add(time.Hour)), ErrStale},
		"BadSignature":    {VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)}, ts, []byte("x"), good, now), ErrBadSignature},
		"NilRequest":      {SignWebhookRequest(nil, secret, body, "id", ts), ErrNilRequest},
	}
	seen := map[string]string{}
	for name, tc := range cases {
		t.Run("CRY-036 "+name+" is produced and matched with errors.Is", func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, tc.err, tc.want)
			msg := tc.err.Error()
			if other, dup := seen[msg]; dup {
				t.Fatalf("error text of %s repeats %s: each error needs a unique tag", name, other)
			}
			seen[msg] = name
		})
	}
	// The five verify errors are distinct values.
	require.NotErrorIs(t, ErrStale, ErrBadSignature)
	require.NotErrorIs(t, ErrMalformedHeader, ErrMissingHeader)
	assert.NotErrorIs(t, ErrMissingSecret, ErrBadSignature)
}

func TestSignThenVerifyRequest(t *testing.T) {
	t.Parallel()

	t.Run("CRY-001 a signed request verifies with the headers it carries", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_800_000_000, 0)
		secret := []byte("whsec_roundtrip")
		body := []byte(`{"a":1}`)
		ts := testUnix(now)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.com/hook", nil)
		require.NoError(t, SignWebhookRequest(req, secret, body, "del-1", ts))

		err := VerifyWebhookSignature(SigningSecrets{Current: NewSecret(secret)},
			req.Header.Get("X-Strait-Timestamp"), body, req.Header.Get("X-Strait-Signature"), now)
		require.NoError(t, err)
	})
}

func unixTime(sec int64) time.Time { return time.Unix(sec, 0) }
