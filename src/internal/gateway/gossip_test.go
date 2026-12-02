package gateway

import (
	"net/http/httptest"
	"testing"
	"time"

	"p3/internal/blocks"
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
	waitMatch(t, rightTree, "b1", keys, len(keys))
}

// TestPartitionHealResyncs checks that a cut link stops the spread and the next pull after heal catches up.
func TestPartitionHealResyncs(t *testing.T) {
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

	leftTree.Add("b1", keys[:1])
	waitMatch(t, rightTree, "b1", keys, 1)

	left.Partition(rightSrv.URL)
	right.Partition(leftSrv.URL)
	leftTree.Add("b1", keys)
	time.Sleep(150 * time.Millisecond)
	if got := rightTree.Match("b1", keys); got != 1 {
		t.Fatalf("partitioned match %d, want 1", got)
	}

	left.Heal(rightSrv.URL)
	right.Heal(leftSrv.URL)
	waitMatch(t, rightTree, "b1", keys, len(keys))
}

// TestRestartedGatewayCatchesUp checks that a new empty gateway pulls the survivor's prefix.
func TestRestartedGatewayCatchesUp(t *testing.T) {
	keys := makeKeys(2)
	liveTree := NewTree()
	live := New(RandomPolicy{}, nil, liveTree, nil)
	liveSrv := httptest.NewServer(live)
	defer liveSrv.Close()
	defer live.StopSync()

	oldTree := NewTree()
	old := New(RandomPolicy{}, nil, oldTree, nil)
	oldSrv := httptest.NewServer(old)
	live.Sync(liveSrv.URL, []string{oldSrv.URL}, 20*time.Millisecond)
	old.Sync(oldSrv.URL, []string{liveSrv.URL}, 20*time.Millisecond)

	liveTree.Add("b1", keys)
	waitMatch(t, oldTree, "b1", keys, len(keys))
	old.StopSync()
	oldSrv.Close()

	freshTree := NewTree()
	fresh := New(RandomPolicy{}, nil, freshTree, nil)
	freshSrv := httptest.NewServer(fresh)
	defer freshSrv.Close()
	defer fresh.StopSync()
	fresh.Sync(freshSrv.URL, []string{liveSrv.URL}, 20*time.Millisecond)
	waitMatch(t, freshTree, "b1", keys, len(keys))
	if liveTree.Match("b1", keys) != len(keys) {
		t.Fatal("survivor lost its prefix")
	}
}

func waitMatch(t *testing.T, tree *Tree, id BackendID, keys []blocks.Key, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if tree.Match(id, keys) == n {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("match %d, want %d", tree.Match(id, keys), n)
}

// an eviction told to one gateway has to reach the other one too (S3)
func TestEvictSpreadsBetweenGateways(t *testing.T) {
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
	waitMatch(t, rightTree, "b1", keys, len(keys))
	rightTree.Remove("b1", keys[0])
	waitMatch(t, leftTree, "b1", keys, 0)
}