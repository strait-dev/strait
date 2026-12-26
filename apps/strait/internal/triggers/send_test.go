package triggers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/workflows"
)

func TestCheckSend_REST584_WhatASendNeeds(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		req   SendRequest
		field string
	}{
		"a source":                       {req: SendRequest{Source: "billing"}},
		"a key":                          {req: SendRequest{Key: "order-42"}},
		"both":                           {req: SendRequest{Source: "billing", Key: "order-42"}},
		"a prefix":                       {req: SendRequest{KeyPrefix: "order-"}},
		"a source and a prefix":          {req: SendRequest{Source: "billing", KeyPrefix: "order-"}},
		"a later page":                   {req: SendRequest{KeyPrefix: "order-", After: "order-1"}},
		"neither":                        {req: SendRequest{Payload: json.RawMessage(`{}`)}, field: "source"},
		"a key and a prefix":             {req: SendRequest{Key: "a", KeyPrefix: "a"}, field: "key_prefix"},
		"after without a prefix":         {req: SendRequest{Key: "a", After: "a"}, field: "after"},
		"a source on a later page":       {req: SendRequest{Source: "b", KeyPrefix: "a", After: "a"}, field: "source"},
		"a key of the server":            {req: SendRequest{Key: domain.SpawnAwaitEventKeyPrefix + "x"}, field: "key"},
		"a control character":            {req: SendRequest{Key: "a\nb"}, field: "key"},
		"a key that is too long":         {req: SendRequest{Key: strings.Repeat("k", MaxEventKeyLength+1)}, field: "key"},
		"a dedupe key that is too long":  {req: SendRequest{Key: "a", DedupeKey: strings.Repeat("k", MaxDedupeKeyLength+1)}, field: "dedupe_key"},
		"a payload that is not JSON":     {req: SendRequest{Key: "a", Payload: json.RawMessage(`{`)}, field: "payload"},
		"a prefix of keys of the server": {req: SendRequest{KeyPrefix: domain.SpawnAwaitEventKeyPrefix}, field: "key_prefix"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := checkSend(&tc.req)
			if tc.field == "" {
				require.NoError(t, err)
				return
			}
			var invalid *InvalidError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, tc.field, invalid.Field)
		})
	}

	t.Run("a sender of one environment must say what it reaches", func(t *testing.T) {
		t.Parallel()
		require.Error(t, checkSend(&SendRequest{Key: "a", Sender: Sender{EnvironmentID: "env"}}))
	})
}

func TestDedupeKey_REST585_EachPageIsAnEventOfItsOwn(t *testing.T) {
	t.Parallel()
	first := dedupeKey(&SendRequest{DedupeKey: "d", KeyPrefix: "order-"})
	second := dedupeKey(&SendRequest{DedupeKey: "d", KeyPrefix: "order-", After: "order-1"})
	third := dedupeKey(&SendRequest{DedupeKey: "d", KeyPrefix: "order-", After: "order-2"})
	assert.Equal(t, "d", first)
	assert.NotEqual(t, first, second)
	assert.NotEqual(t, second, third)
	assert.Equal(t, second, dedupeKey(&SendRequest{DedupeKey: "d", KeyPrefix: "order-", After: "order-1"}))
	assert.LessOrEqual(t, len(second), MaxDedupeKeyLength)
	assert.Empty(t, dedupeKey(&SendRequest{KeyPrefix: "order-", After: "order-1"}), "a page without a dedupe key has none")
}

func TestVerifySignature_REST584_ASourceWithHalfASignatureTakesNothing(t *testing.T) {
	t.Parallel()
	signatures := Signatures{
		Decrypt: func(b []byte) ([]byte, error) { return b, nil },
		Validate: func(_, secret string, _ []byte, header string) (string, error) {
			if header != secret {
				return "", errors.New("no match")
			}
			return header, nil
		},
	}
	full := domain.EventSource{ID: "s", SignatureAlgorithm: algorithmHMACSHA256, SignatureHeader: "X-Sig", SignatureSecretEnc: []byte("ok")}
	for name, tc := range map[string]struct {
		change func(*domain.EventSource)
		header string
		want   error
	}{
		"valid":        {header: "ok"},
		"wrong":        {header: "no", want: ErrSignatureInvalid},
		"missing":      {want: ErrSignatureMissing},
		"no algorithm": {change: func(s *domain.EventSource) { s.SignatureAlgorithm = "" }, header: "ok", want: ErrSignatureMisconfigured},
		"no secret":    {change: func(s *domain.EventSource) { s.SignatureSecretEnc = nil }, header: "ok", want: ErrSignatureMisconfigured},
		"no header":    {change: func(s *domain.EventSource) { s.SignatureHeader = "" }, header: "ok", want: ErrSignatureMisconfigured},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := full
			if tc.change != nil {
				tc.change(&source)
			}
			key, err := signatures.verify(&source, nil, func(string) string { return tc.header })
			require.ErrorIs(t, err, tc.want)
			assert.Equal(t, tc.want == nil, key != "")
		})
	}
}

func TestRefusalReason_REST584_WhatIsFinalForAnEvent(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err    error
		reason string
		final  bool
	}{
		"a refusal of a starter":      {err: &RefusedError{Reason: "pipeline_disabled"}, reason: "pipeline_disabled", final: true},
		"a refusal of a workflow":     {err: &workflows.Error{Code: "conflict", Status: 409}, reason: "conflict", final: true},
		"an error of the server":      {err: &workflows.Error{Code: "internal", Status: 500}, reason: "internal"},
		"an error nothing else knows": {err: context.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reason, final := refusalReason(tc.err)
			assert.Equal(t, tc.reason, reason)
			assert.Equal(t, tc.final, final)
		})
	}
}
