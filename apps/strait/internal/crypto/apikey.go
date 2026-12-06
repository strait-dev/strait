package crypto

// HashAPIKey returns the stored form of a raw API key. This is the single
// canonical hashing function for API keys: the HTTP API, the gRPC worker plane,
// key auto-rotation, and the pentest seeding tool all delegate to it so their
// hashes cannot silently diverge (a divergence would make seeded or worker keys
// unauthable against the rest of the system).
func HashAPIKey(key string) string {
	return HashToken(TokenKindAPIKey, key)
}
