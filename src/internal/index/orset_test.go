package index

import (
	"math/rand"
	"testing"

	"p3/internal/blocks"
)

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

// TestDeltaToEmptyPeer checks that a peer with no clock receives every live dot.
func TestDeltaToEmptyPeer(t *testing.T) {
	e1 := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	e2 := Entry{Backend: "b1", Incarnation: 1, Key: key(2)}
	a := New("a")
	a.Add(e1)
	a.Add(e2)

	same(t, a.Delta(New("b")).Entries(), map[Entry]int{e1: 1, e2: 1})
}

// TestDeltaSkipsSeenDots checks that a peer who already merged the first add only receives the next one.
func TestDeltaSkipsSeenDots(t *testing.T) {
	e1 := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	e2 := Entry{Backend: "b1", Incarnation: 1, Key: key(2)}
	a := New("a")
	a.Add(e1)
	peer := a.Merge(New("b"))
	a.Add(e2)

	same(t, a.Delta(peer).Entries(), map[Entry]int{e2: 1})
}

// TestDeltaOmitsRemoved checks that a removed dot is not offered to a peer who has not seen it.
func TestDeltaOmitsRemoved(t *testing.T) {
	e := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	a := New("a")
	a.Add(e)
	a.Remove(e)

	same(t, a.Delta(New("b")).Entries(), map[Entry]int{})
}

// TestEmptyReplicaCatchesUp checks that one exchange fills an empty replica and leaves the sender intact.
func TestEmptyReplicaCatchesUp(t *testing.T) {
	e1 := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	e2 := Entry{Backend: "b1", Incarnation: 1, Key: key(2)}
	a := New("a")
	a.Add(e1)
	a.Add(e2)
	b := New("b")

	gotA, gotB := Exchange(a, b)
	want := map[Entry]int{e1: 1, e2: 1}
	same(t, gotA.Entries(), want)
	same(t, gotB.Entries(), want)
	same(t, a.Entries(), want)
	same(t, b.Entries(), map[Entry]int{})
}

// TestExchangeKeepsSeenDots checks that a second round only adds the new dot and does not drop the one both sides store.
func TestExchangeKeepsSeenDots(t *testing.T) {
	e1 := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	e2 := Entry{Backend: "b1", Incarnation: 1, Key: key(2)}
	a := New("a")
	a.Add(e1)
	b := a.Merge(New("b"))
	b.id = "b"
	a.Add(e2)

	gotA, gotB := Exchange(a, b)
	want := map[Entry]int{e1: 1, e2: 1}
	same(t, gotA.Entries(), want)
	same(t, gotB.Entries(), want)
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

// reference model of one replica, every add has an id, removes mark the ids they saw
type model struct {
	adds    map[int]Entry
	removed map[int]bool
	floor   map[string]uint64
}

func newModel() *model {
	return &model{adds: map[int]Entry{}, removed: map[int]bool{}, floor: map[string]uint64{}}
}

func (m *model) merge(o *model) {
	for id, e := range o.adds {
		m.adds[id] = e
	}
	for id := range o.removed {
		m.removed[id] = true
	}
	for b, n := range o.floor {
		if n > m.floor[b] {
			m.floor[b] = n
		}
	}
}

func (m *model) clone() *model {
	c := newModel()
	c.merge(m)
	return c
}

// entries the model says should be live
func (m *model) live() map[Entry]int {
	out := map[Entry]int{}
	for id, e := range m.adds {
		if !m.removed[id] && e.Incarnation >= m.floor[e.Backend] {
			out[e]++
		}
	}
	return out
}

// S2 S3 S4 random adds, evicts and restarts on 3 gateways, synced in random order with duplicates
func TestRandomAddEvict(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		names := []string{"g1", "g2", "g3"}
		reps := []*Index{New("g1"), New("g2"), New("g3")}
		models := []*model{newModel(), newModel(), newModel()}
		nextID := 0
		inc := map[string]uint64{"b1": 1, "b2": 1}

		randEntry := func() Entry {
			b := []string{"b1", "b2"}[rng.Intn(2)]
			n := inc[b]
			if n > 1 && rng.Intn(2) == 0 {
				n-- // sometimes a stale incarnation
			}
			return Entry{Backend: b, Incarnation: n, Key: key(byte(rng.Intn(4)))}
		}

		for step := 0; step < 60; step++ {
			r := rng.Intn(3)
			switch op := rng.Intn(10); {
			case op < 4: // add
				e := randEntry()
				if e.Incarnation >= models[r].floor[e.Backend] {
					models[r].adds[nextID] = e
					nextID++
					if e.Incarnation > models[r].floor[e.Backend] {
						models[r].floor[e.Backend] = e.Incarnation
					}
				}
				reps[r].Add(e)
			case op < 6: // evict
				e := randEntry()
				for id, a := range models[r].adds {
					if a == e {
						models[r].removed[id] = true
					}
				}
				reps[r].Remove(e)
			case op < 7: // backend restarts with a new incarnation
				b := []string{"b1", "b2"}[rng.Intn(2)]
				inc[b]++
				if inc[b] > models[r].floor[b] {
					models[r].floor[b] = inc[b]
				}
				reps[r].Learn(b, inc[b])
			case op < 9: // one way full merge, sometimes twice
				o := rng.Intn(3)
				times := 1 + rng.Intn(2)
				for i := 0; i < times; i++ {
					reps[r] = reps[r].Merge(reps[o])
					models[r].merge(models[o])
				}
			default: // exchange both ways
				o := rng.Intn(3)
				if o == r {
					continue
				}
				reps[r], reps[o] = Exchange(reps[r], reps[o])
				mr, mo := models[r].clone(), models[o].clone()
				mr.merge(models[o])
				mo.merge(models[r])
				models[r], models[o] = mr, mo
			}
			for i := range reps {
				if !sameMap(reps[i].Entries(), models[i].live()) {
					t.Fatalf("seed %d step %d: %s has %v, model says %v",
						seed, step, names[i], reps[i].Entries(), models[i].live())
				}
			}
		}

		// everyone syncs with everyone, all three must match (S2)
		for round := 0; round < 2; round++ {
			for i := range reps {
				for j := range reps {
					if i != j {
						reps[i], reps[j] = Exchange(reps[i], reps[j])
					}
				}
			}
		}
		for i := 1; i < 3; i++ {
			if !sameMap(reps[0].Entries(), reps[i].Entries()) {
				t.Fatalf("seed %d: g1 and %s differ after full sync", seed, names[i])
			}
		}
	}
}

func sameMap(a, b map[Entry]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// a remove on one gateway has to reach the other one through Exchange
func TestRemoveSpreadsByExchange(t *testing.T) {
	e := Entry{Backend: "b1", Incarnation: 1, Key: key(1)}
	a, b := New("g1"), New("g2")
	a.Add(e)
	a, b = Exchange(a, b)
	b.Remove(e)
	a, b = Exchange(a, b)
	if a.Contains(e) || b.Contains(e) {
		t.Fatalf("removed entry still there, g1 %v g2 %v", a.Contains(e), b.Contains(e))
	}
}