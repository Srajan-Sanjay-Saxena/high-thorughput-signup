package shard

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

const googlePrefix = "google:"

// UserIDGenerator derives a deterministic userId from the Google account,
// so every server computes the same id (and the same shard) for the same user.
type UserIDGenerator struct {
	secret []byte
}

func NewUserIDGenerator(secret string) *UserIDGenerator {
	return &UserIDGenerator{secret: []byte(secret)}
}

// Generate returns hex(HMAC-SHA256(secret, "google:" + googleSub)): 64 characters.
func (g *UserIDGenerator) Generate(googleSub string) string {
	mac := hmac.New(sha256.New, g.secret)
	mac.Write([]byte(googlePrefix))
	mac.Write([]byte(googleSub))
	return hex.EncodeToString(mac.Sum(nil))
}
