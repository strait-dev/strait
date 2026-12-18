package debug

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
)

func testKey(t *testing.T) crypto.Secret {
	t.Helper()
	key, err := crypto.NewHiddenFieldKey()
	require.NoError(t, err)
	return key
}

func redactorFor(t *testing.T, policy Policy) *Redactor {
	t.Helper()
	r, err := NewRedactor(policy)
	require.NoError(t, err)
	return r
}

func hashOf(t *testing.T, key crypto.Secret, value string) string {
	t.Helper()
	hash, err := crypto.HashHiddenField(key, []byte(value))
	require.NoError(t, err)
	return hash
}

func TestRedactText(t *testing.T) {
	t.Parallel()
	key := testKey(t)
	const stripe = "sk_live_" + "0123456789abcdefABCDEF"
	r := redactorFor(t, Policy{Reader: ReaderProject, Key: key, Sealed: []crypto.Secret{
		crypto.NewSecretString("p4ss/w rd"), crypto.NewSecretString("2468"), crypto.NewSecretString("1"),
		crypto.NewSecretString(`{"access_token":"tok-access-1"}`),
	}})
	hash := func(value string) string { return hashOf(t, key, value) }

	for name, tc := range map[string]struct{ in, want string }{
		"DBG-022 a known secret format becomes its hash and the rest stays": {"key " + stripe + " refused", "key " + hash(stripe) + " refused"},
		"DBG-022 a private key is hidden with its body":                     {"-----BEGIN PRIVATE KEY-----\nMIIE", hash("-----BEGIN PRIVATE KEY-----\nMIIE")},
		"DBG-023 a sealed value is hidden inside a text":                    {"login p4ss/w rd failed", "login " + hash("p4ss/w rd") + " failed"},
		"DBG-023 a sealed value written for a URL is hidden":                {"GET /p4ss%2Fw+rd", "GET /" + hash("p4ss%2Fw+rd")},
		"DBG-023 a part of a sealed document is hidden":                     {"got tok-access-1", "got " + hash("tok-access-1")},
		"DBG-023 a short sealed value is hidden as a whole value":           {"2468", hash("2468")},
		"DBG-023 a short sealed value inside a text is not looked for":      {"order 2468 of 1", "order 2468 of 1"},
		"DBG-024 query values, user and fragment of a URL are hashed": {
			"call https://me:pw@x.io/a?token=abc&b=&flag#frag now",
			"call https://" + hash("me:pw") + "@x.io/a?token=" + hash("abc") + "&b=&" + hash("flag") + "#" + hash("frag") + " now",
		},
		"DBG-024 a password with a slash is hashed whole": {"postgres://me:p/w@db:5432/x", "postgres://" + hash("me:p/w") + "@db:5432/x"},
		"DBG-024 a port is not a password":                {"http://db:5432/@me", "http://db:5432/@me"},
		"DBG-024 a path with a query is redacted":         {"GET /cb?code=abc&state=d", "GET /cb?code=" + hash("abc") + "&state=" + hash("d")},
		"DBG-024 a header line keeps only its name": {
			"sent Authorization: Basic dTpw\nand X-Tenant: acme\r\nok",
			"sent Authorization: " + hash("Basic dTpw") + "\nand X-Tenant: " + hash("acme") + "\r\nok",
		},
		"a plain text stays": {"payment 42 of 100: ok", "payment 42 of 100: ok"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, r.text(tc.in))
		})
	}
}

func TestRedactValue(t *testing.T) {
	t.Parallel()
	key := testKey(t)
	hash := func(value string) string { return hashOf(t, key, value) }
	const token = "ghp_" + "0123456789abcdefABCDEF"
	policy := Policy{
		Reader: ReaderProject, Key: key, HiddenFields: []string{"user.email", "answer"},
		Sealed: []crypto.Secret{crypto.NewSecretString("13572468")},
	}
	redact := func(t *testing.T, p Policy, in string) string {
		t.Helper()
		out, err := Redact(redactorFor(t, p), json.RawMessage(in))
		require.NoError(t, err)
		return string(out)
	}

	t.Run("DBG-024 every value under headers is hashed and the names stay", func(t *testing.T) {
		t.Parallel()
		assert.JSONEq(t, `{"request_headers":{"Accept":"`+hash("a")+`","Via":["`+hash("b")+`"]},"cookie":"`+hash("c")+`"}`,
			redact(t, policy, `{"request_headers":{"Accept":"a","Via":["b"]},"cookie":"c"}`))
	})
	t.Run("DBG-026 the hidden fields of the project are hashes, also in a list", func(t *testing.T) {
		t.Parallel()
		assert.JSONEq(t, `[{"user":{"email":"`+hash(`"a@b.c"`)+`","n":1.50}}]`, redact(t, policy, `[{"user":{"email":"a@b.c","n":1.50}}]`))
	})
	t.Run("DBG-022 a secret in JSON held in a string is found behind its escapes", func(t *testing.T) {
		t.Parallel()
		out := redact(t, policy, `{"body":"{\"t\":\"\\u0067hp_0123456789abcdefABCDEF\"}"}`)
		assert.Contains(t, out, hash(token))
	})
	t.Run("DBG-023 a sealed number is hidden", func(t *testing.T) {
		t.Parallel()
		assert.JSONEq(t, `{"pin":"`+hash("13572468")+`","n":12345678901234567890}`, redact(t, policy, `{"pin":13572468,"n":12345678901234567890}`))
	})
	t.Run("a value that is not JSON is hidden whole", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, `"`+hash("{oops")+`"`, redact(t, policy, "{oops"))
	})

	t.Run("DBG-026 an output is hidden by its key, or by a path below it", func(t *testing.T) {
		t.Parallel()
		out, err := Redact(redactorFor(t, policy), []domain.RunOutput{
			{OutputKey: "answer", Value: json.RawMessage(`"Jane is ill"`)},
			{OutputKey: "user", Value: json.RawMessage(`{"email":"a@b.c","id":7}`)},
		})
		require.NoError(t, err)
		assert.Equal(t, `"`+hash(`"Jane is ill"`)+`"`, string(out[0].Value))
		assert.JSONEq(t, `{"email":"`+hash(`"a@b.c"`)+`","id":7}`, string(out[1].Value))
	})
}

func TestRedactForReader(t *testing.T) {
	t.Parallel()
	key := testKey(t)
	hash := func(value string) string { return hashOf(t, key, value) }
	bundle := domain.DebugBundle{
		Run: &domain.JobRun{
			Status: domain.RunStateFailed, FailureReason: domain.FailureReasonJobError, Error: "card of Jane declined",
			Payload: json.RawMessage(`{"a": 1}`), ResultRef: &domain.ValueRef{Key: "values/p/v", Size: 9},
			Metadata: map[string]string{"customer": "jane"}, Tags: map[string]string{"team": "pay"},
			IdempotencyKey: "order-jane", ConcurrencyKey: "customer-jane",
			DeclaredError: &domain.DeclaredError{Type: "card_declined", Message: "Jane", Data: json.RawMessage(`{"b":2}`)},
		},
		Events: []domain.RunEvent{
			{Type: domain.EventStateChange, Message: "run moved to running", Data: json.RawMessage(`{"reason":"Jane asked","to":"canceled"}`)},
			{Type: domain.EventLog, Message: "hello Jane", Data: json.RawMessage(`{}`)},
			{Type: domain.EventStateChange, Message: "run moved to Jane", Data: json.RawMessage(`{}`)},
		},
		Checkpoints: []domain.RunCheckpoint{{Source: "sdk", State: json.RawMessage(`{"s":1}`)}},
		Outputs:     []domain.RunOutput{{OutputKey: "k", Value: json.RawMessage(`2`)}},
	}
	redact := func(t *testing.T, policy Policy) domain.DebugBundle {
		t.Helper()
		policy.Key = key
		out, err := Redact(redactorFor(t, policy), bundle)
		require.NoError(t, err)
		return out
	}

	t.Run("DBG-025 every reader gets the kind of failure and a hash of its text", func(t *testing.T) {
		t.Parallel()
		for _, policy := range []Policy{{Reader: ReaderProject}, {}, {ValuesAllowed: true}} {
			out := redact(t, policy)
			assert.Equal(t, domain.FailureReasonJobError, out.Run.FailureReason)
			assert.Equal(t, "the job failed ("+hash("card of Jane declined")+")", out.Run.Error)
			assert.Equal(t, hash("Jane"), out.Run.DeclaredError.Message)
			assert.Equal(t, "card_declined", out.Run.DeclaredError.Type)
			assert.NotContains(t, string(out.Events[0].Data), "Jane")
		}
	})
	t.Run("DBG-026 the project and an allowed support reader get the values", func(t *testing.T) {
		t.Parallel()
		for _, policy := range []Policy{{Reader: ReaderProject}, {ValuesAllowed: true}} {
			out := redact(t, policy)
			assert.JSONEq(t, `{"a":1}`, string(out.Run.Payload))
			assert.JSONEq(t, `2`, string(out.Outputs[0].Value))
			assert.Equal(t, "hello Jane", out.Events[1].Message)
			assert.Equal(t, "values/p/v", out.Run.ResultRef.Key)
			assert.Equal(t, map[string]string{"team": "pay"}, out.Run.Tags)
			assert.Equal(t, "order-jane", out.Run.IdempotencyKey)
			assert.Equal(t, "customer-jane", out.Run.ConcurrencyKey)
		}
	})
	t.Run("DBG-026 the zero policy is a support reader, who gets hashes of all values", func(t *testing.T) {
		t.Parallel()
		out := redact(t, Policy{})
		assert.Equal(t, `"`+hash(`{"a":1}`)+`"`, string(out.Run.Payload))
		assert.Equal(t, `"`+hash(`{"b":2}`)+`"`, string(out.Run.DeclaredError.Data))
		assert.Equal(t, `"`+hash(`{"s":1}`)+`"`, string(out.Checkpoints[0].State))
		assert.Equal(t, `"`+hash(`2`)+`"`, string(out.Outputs[0].Value))
		assert.Equal(t, hash("values/p/v"), out.Run.ResultRef.Key)
		assert.Equal(t, map[string]string{"customer": hash("jane")}, out.Run.Metadata)
		assert.Equal(t, map[string]string{"team": hash("pay")}, out.Run.Tags)
		assert.Equal(t, hash("order-jane"), out.Run.IdempotencyKey)
		assert.Equal(t, hash("customer-jane"), out.Run.ConcurrencyKey)
		assert.Equal(t, "run moved to running", out.Events[0].Message)
		assert.Equal(t, hash("hello Jane"), out.Events[1].Message)
		assert.Equal(t, hash("run moved to Jane"), out.Events[2].Message, "the type of an event is the customer's word")
		raw, err := json.Marshal(out)
		require.NoError(t, err)
		assert.NotContains(t, strings.ToLower(string(raw)), "jane")
	})
}

func TestRedactLinkPathForSupport(t *testing.T) {
	t.Parallel()
	key := testKey(t)
	hash := func(value string) string { return hashOf(t, key, value) }
	const in = "call https://me@x.io/users/jane?id=7 and https://x.io then http://x.io/"

	t.Run("DBG-036 a support reader gets the host of a URL and a hash of its path", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "call https://"+hash("me")+"@x.io/"+hash("users/jane")+"?id="+hash("7")+" and https://x.io then http://x.io/",
			redactorFor(t, Policy{Key: key}).text(in))
	})
	t.Run("DBG-036 the path stays when the grant allows values", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, redactorFor(t, Policy{Key: key, ValuesAllowed: true}).text(in), "@x.io/users/jane?id=")
	})
}

func TestRedactFailsClosed(t *testing.T) {
	t.Parallel()

	t.Run("DBG-029 a part of a type that redaction cannot read is an error", func(t *testing.T) {
		t.Parallel()
		r := redactorFor(t, Policy{})
		_, err := Redact(r, struct{ Raw []byte }{Raw: []byte("x")})
		require.ErrorIs(t, err, errUnknownPart)
		_, err = Redact(r, struct{ Any any }{Any: "x"})
		require.ErrorIs(t, err, errUnknownPart)
		_, err = Redact(r, struct{ hidden string }{hidden: "x"})
		require.ErrorIs(t, err, errUnknownPart)
	})
	t.Run("a short key is refused and no key makes a new one", func(t *testing.T) {
		t.Parallel()
		_, err := NewRedactor(Policy{Key: crypto.NewSecretString("short")})
		require.ErrorIs(t, err, crypto.ErrHiddenFieldKey)
		first, second := redactorFor(t, Policy{}), redactorFor(t, Policy{})
		assert.NotEqual(t, first.hashText("a"), second.hashText("a"))
	})
}
