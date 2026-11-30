package history

import (
	"crypto/sha256"
	"testing"

	"p3/internal/blocks"
)

func key(b byte) blocks.Key { return blocks.Key{b} }
func sum(s string) [32]byte { return sha256.Sum256([]byte(s)) }

// a clean history passes every check
func TestCleanHistory(t *testing.T) {
	evs := []Event{
		{Op: "put", Key: key(1), Sum: sum("a"), N: 2},
		{Op: "put", Key: key(2), Sum: sum("b"), N: 2},
		{Op: "prefix", Keys: []blocks.Key{key(1), key(2), key(3)}, N: 2},
		{Op: "crash", Node: "s1"},
		{Op: "get", Key: key(1), Sum: sum("a"), Found: true},
		{Op: "prefill", Keys: []blocks.Key{key(1)}, Sum: sum("out")},
		{Op: "prefill", Keys: []blocks.Key{key(1)}, Sum: sum("out")},
	}
	if bad := CheckAll(evs); len(bad) != 0 {
		t.Fatalf("clean history flagged %v", bad)
	}
}

// each bad history is caught by its check
func TestCatchesViolations(t *testing.T) {
	cases := []struct {
		name string
		evs  []Event
	}{
		{"K1 wrong bytes", []Event{
			{Op: "put", Key: key(1), Sum: sum("a"), N: 2},
			{Op: "get", Key: key(1), Sum: sum("corrupt"), Found: true},
		}},
		{"K2 prefix too long", []Event{
			{Op: "put", Key: key(1), Sum: sum("a"), N: 2},
			{Op: "prefix", Keys: []blocks.Key{key(1), key(2)}, N: 2},
		}},
		{"K3 lost after one crash", []Event{
			{Op: "put", Key: key(1), Sum: sum("a"), N: 2},
			{Op: "crash", Node: "s1"},
			{Op: "get", Key: key(1), Found: false, N: 1},
		}},
		{"K5 different output", []Event{
			{Op: "prefill", Keys: []blocks.Key{key(1)}, Sum: sum("x")},
			{Op: "prefill", Keys: []blocks.Key{key(1)}, Sum: sum("y")},
		}},
	}
	for _, c := range cases {
		if bad := CheckAll(c.evs); len(bad) == 0 {
			t.Errorf("%s not caught", c.name)
		}
	}
}

// misses are fine after two crashes, timeouts or other faults
func TestAllowedMisses(t *testing.T) {
	evs := []Event{
		{Op: "put", Key: key(1), Sum: sum("a"), N: 2},
		{Op: "put", Key: key(2), Sum: sum("b"), N: 2},
		{Op: "crash"},
		{Op: "crash"},
		{Op: "get", Key: key(1), Found: false, N: 1},
		{Op: "put", Key: key(3), Sum: sum("c"), N: 2},
		{Op: "get", Key: key(3), Found: false, N: 0},
		{Op: "fault"},
		{Op: "get", Key: key(3), Found: false, N: 2},
	}
	if bad := CheckAll(evs); len(bad) != 0 {
		t.Fatalf("allowed misses flagged %v", bad)
	}
}

// a put whose reply got lost still counts, the node may have stored it
func TestWriteInDoubt(t *testing.T) {
	evs := []Event{
		{Op: "write", Key: key(1), Sum: sum("a")},
		{Op: "prefix", Keys: []blocks.Key{key(1)}, N: 1},
		{Op: "get", Key: key(1), Sum: sum("a"), Found: true},
		{Op: "put", Key: key(1), Sum: sum("a"), N: 0},
	}
	if bad := CheckAll(evs); len(bad) > 0 {
		t.Fatalf("in doubt write flagged %v", bad)
	}
}