package blockkey

import (
	"crypto/sha256"
	"strings"
	"testing"
)

// shared prefix -> same keys, then diverge
func TestSharedPrefix(t *testing.T) {
	prefix := strings.Repeat("a", BlockSize*3)
	a := MakeKeys(prefix + strings.Repeat("x", BlockSize))
	b := MakeKeys(prefix + strings.Repeat("y", BlockSize))

	for i := 0; i < 3; i++ {
		if a[i] != b[i] {
			t.Errorf("key %d differs on shared prefix", i)
		}
	}
	if a[3] == b[3] {
		t.Errorf("key 3 same after prompts diverge")
	}
}

// same block, different parent -> different key
func TestChained(t *testing.T) {
	blk := strings.Repeat("z", BlockSize)
	a := MakeKeys(strings.Repeat("1", BlockSize) + blk)
	b := MakeKeys(strings.Repeat("2", BlockSize) + blk)
	if a[1] == b[1] {
		t.Errorf("key ignores parent block")
	}
}

// k1 = H(b1), k2 = H(k1, b2), gateway relies on this
func TestKeyFormula(t *testing.T) {
	b1 := strings.Repeat("a", BlockSize)
	b2 := strings.Repeat("b", BlockSize)
	keys := MakeKeys(b1 + b2)

	k1 := Key(sha256.Sum256([]byte(b1)))
	k2 := Key(sha256.Sum256(append(k1[:], b2...)))
	if keys[0] != k1 || keys[1] != k2 {
		t.Errorf("keys don't match design doc formula")
	}
}

// partial last block gets no key
func TestPartialBlock(t *testing.T) {
	keys := MakeKeys(strings.Repeat("q", BlockSize*2+10))
	if len(keys) != 2 {
		t.Errorf("expected 2 keys, got %d", len(keys))
	}
}