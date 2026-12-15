package shard

import (
	"encoding/hex"
	"testing"
)

const testSecret = "test-secret-0123456789abcdefghijklmnop"

func TestUserIDGeneratorGenerate_ForSameGoogleSub_ReturnsSameUserID(t *testing.T) {
	g := NewUserIDGenerator(testSecret)

	a := g.Generate("110169484474386276334")
	b := g.Generate("110169484474386276334")

	if a != b {
		t.Fatalf("same googleSub produced different ids: %q vs %q", a, b)
	}
}

func TestUserIDGeneratorGenerate_ForAnyGoogleSub_Returns64CharHex(t *testing.T) {
	id := NewUserIDGenerator(testSecret).Generate("1001")

	if len(id) != 64 {
		t.Fatalf("len(id) = %d, want 64 (fits size:64 column)", len(id))
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Fatalf("id is not hex: %v", err)
	}
}

func TestUserIDGeneratorGenerate_ForDifferentSubOrSecret_ReturnsDifferentUserID(t *testing.T) {
	g := NewUserIDGenerator(testSecret)
	other := NewUserIDGenerator(testSecret + "-other")

	if g.Generate("1001") == g.Generate("1002") {
		t.Fatal("different googleSubs produced the same id")
	}
	if g.Generate("1001") == other.Generate("1001") {
		t.Fatal("different secrets produced the same id: a secret change must change ids")
	}
}
