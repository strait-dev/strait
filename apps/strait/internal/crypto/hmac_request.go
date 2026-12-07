package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// SignRequest returns the "v1=<hex>" signature of a request: HMAC-SHA256 over
// the unix-seconds timestamp, the run ID where the request is about a run, and
// the exact body bytes, joined by dots. An empty runID leaves its part and its
// dot out. An empty secret returns "", so no signature is ever made without a
// key.
func SignRequest(secret []byte, timestamp, runID string, body []byte) string {
	if len(secret) == 0 {
		return ""
	}
	sum := requestMAC(secret, timestamp, runID, body)
	var sigHex hmacSignatureHex
	hex.Encode(sigHex[:], sum[:])
	return webhookV1SignatureHeader(sigHex)
}

func requestMAC(secret []byte, timestamp, runID string, body []byte) [sha256.Size]byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write(hmacSigningSeparator)
	if runID != "" {
		_, _ = mac.Write([]byte(runID))
		_, _ = mac.Write(hmacSigningSeparator)
	}
	_, _ = mac.Write(body)
	var sum [sha256.Size]byte
	mac.Sum(sum[:0])
	return sum
}
