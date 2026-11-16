// Package blocks holds the shared block-key type used by every component.
package blocks

import (
	"crypto/sha256"
	"encoding/hex"
)

// Key is a chained block hash.
type Key [32]byte

// BlockSize is the number of characters in one block. A trailing partial block has no key.
const BlockSize = 64

// Split cuts text into full blocks and returns one key per block.
// The first key is H(block). Each later key is H(previous key || block).
func Split(text string) []Key {
	var keys []Key

	for start := 0; start+BlockSize <= len(text); start += BlockSize {
		block := []byte(text[start : start+BlockSize])
		input := block
		// Fold the previous key into the hash so the same text after a different prefix is a different block.
		if len(keys) > 0 {
			previous := keys[len(keys)-1]
			input = append(previous[:], block...)
		}
		keys = append(keys, Key(sha256.Sum256(input)))
	}
	return keys
}

// String returns a short hex prefix for logs.
func (k Key) String() string {
	return hex.EncodeToString(k[:4])
}
