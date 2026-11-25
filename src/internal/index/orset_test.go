package index

import "testing"

import "p3/internal/blocks"

func key(n byte) blocks.Key {
	var k blocks.Key
	k[0] = n
	return k
}

func duplicate(s *Index) *Index {
	return s.Merge(New(s.id))
}

func same(t *testing.T, got, want map[Entry]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for e, n := range want {
		if got[e] != n {
			t.Fatalf("entry %+v got %d dots, want %d", e, got[e], n)
		}
	}
}

// TestMergeOrder checks that the same adds and removes meet in one set, in either direction.
func TestMergeOrder(t *testing.T) {
	e1 := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	e2 := Entry{Backend: "b1", Incarnation: 1, Key: key(2)}

	a := New("a")
	a.Add(e1)
	b := a.Merge(New("b"))
	b.id = "b"

	a1, b1 := duplicate(a), duplicate(b)
	b1.id = "b"
	a1.Remove(e1)
	b1.Add(e2)

	a2, b2 := duplicate(a), duplicate(b)
	b2.id = "b"
	b2.Add(e2)
	a2.Remove(e1)

	want := map[Entry]int{e2: 1}
	same(t, a1.Merge(b1).Entries(), want)
	same(t, b1.Merge(a1).Entries(), want)
	same(t, a2.Merge(b2).Entries(), want)
	same(t, b2.Merge(a2).Entries(), want)
}

// TestConcurrentAddSurvivesRemove checks that a new add is kept and the removed dot stays gone.
func TestConcurrentAddSurvivesRemove(t *testing.T) {
	e := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}

	a := New("a")
	a.Add(e)
	b := a.Merge(New("b"))
	b.id = "b"

	b.Remove(e)
	a.Add(e)

	want := map[Entry]int{e: 1}
	same(t, a.Merge(b).Entries(), want)
	same(t, b.Merge(a).Entries(), want)
}

// TestOldIncarnationDoesNotReturn checks that a higher incarnation drops an add the other replica has not sent yet.
func TestOldIncarnationDoesNotReturn(t *testing.T) {
	old := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	a := New("a")
	b := New("b")
	b.Add(old)
	a.Learn("b1", 2)

	same(t, a.Merge(b).Entries(), map[Entry]int{})
	same(t, b.Merge(a).Entries(), map[Entry]int{})
}

// TestAddBelowFloorIsIgnored checks that an add for an older incarnation does not create an entry.
func TestAddBelowFloorIsIgnored(t *testing.T) {
	a := New("a")
	a.Learn("b1", 2)
	a.Add(Entry{Backend: "b1", Incarnation: 1, Key: key(1)})
	same(t, a.Entries(), map[Entry]int{})
}
