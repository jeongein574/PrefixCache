package blockkey

import (
	"crypto/sha256"
	"encoding/hex"
)

type Key [32]byte

const BlockSize = 64 // # of characters that go in one block

// cut text into blocks and returns one key per block (only full blocks are used)
func MakeKeys(text string) []Key {
	var keys []Key

	for start := 0; start+BlockSize <= len(text); start += BlockSize {
		block := []byte(text[start : start+BlockSize])
		// first block is the hash of the block, subsequent blocks are the hash of the prev block + curr block
		input := block
		if len(keys) > 0 {
			previous := keys[len(keys)-1]
			input = append(previous[:], block...)
		}
		keys = append(keys, Key(sha256.Sum256(input)))
	}
	return keys
}

// for debugging
func (k Key) String() string {
	return hex.EncodeToString(k[:4])
}
