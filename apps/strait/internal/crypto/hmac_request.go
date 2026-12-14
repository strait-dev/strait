package crypto

import (
	"crypto/sha256"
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
	return webhookV1SignatureHeader(requestMAC(secret, timestamp, runID, body))
}

func requestMAC(secret []byte, timestamp, runID string, body []byte) [sha256.Size]byte {
	s := hmacBegin(secret)
	hmacWriteString(s, timestamp)
	_, _ = s.hash.Write(hmacSigningSeparator)
	if runID != "" {
		hmacWriteString(s, runID)
		_, _ = s.hash.Write(hmacSigningSeparator)
	}
	if len(body) > 0 {
		_, _ = s.hash.Write(body)
	}
	return hmacEnd(s)
}

func bodyMAC(secret, body []byte) [sha256.Size]byte {
	s := hmacBegin(secret)
	if len(body) > 0 {
		_, _ = s.hash.Write(body)
	}
	return hmacEnd(s)
}
