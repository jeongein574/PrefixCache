package gateway

import (
	"net/http/httptest"
	"testing"
	"time"
)

// TestLiveGatewaysExchange checks that one running gateway's new prefix shows up on the other.
func TestLiveGatewaysExchange(t *testing.T) {
	keys := makeKeys(2)
	leftTree, rightTree := NewTree(), NewTree()
	left := New(RandomPolicy{}, nil, leftTree, nil)
	right := New(RandomPolicy{}, nil, rightTree, nil)
	leftSrv := httptest.NewServer(left)
	rightSrv := httptest.NewServer(right)
	defer leftSrv.Close()
	defer rightSrv.Close()

	left.Sync(leftSrv.URL, []string{rightSrv.URL}, 20*time.Millisecond)
	right.Sync(rightSrv.URL, []string{leftSrv.URL}, 20*time.Millisecond)
	defer left.StopSync()
	defer right.StopSync()

	leftTree.Add("b1", keys)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rightTree.Match("b1", keys) == len(keys) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("peer match %d, want %d", rightTree.Match("b1", keys), len(keys))
}
