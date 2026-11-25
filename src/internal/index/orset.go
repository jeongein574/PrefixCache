package index

import "p3/internal/blocks"

// Entry is one block a backend held at one incarnation.
type Entry struct {
	Backend     string
	Incarnation uint64
	Key         blocks.Key
}

// dot is one add of an entry. A later add of the same entry gets a new dot.
type dot struct {
	replica string
	counter uint64
}

// Index is an observed-remove set. The clock records which dots each replica has seen.
// floor is the newest incarnation learned for each backend. Older entries are not kept.
type Index struct {
	id      string
	clock   map[string]uint64
	floor   map[string]uint64
	entries map[Entry]map[dot]struct{}
}

// New returns an empty index for one replica.
func New(id string) *Index {
	return &Index{
		id:      id,
		clock:   map[string]uint64{},
		floor:   map[string]uint64{},
		entries: map[Entry]map[dot]struct{}{},
	}
}

// Learn records a newer incarnation and drops that backend's older entries.
// The clock is left alone, so the dropped dots stay seen.
func (s *Index) Learn(backend string, incarnation uint64) {
	if incarnation <= s.floor[backend] {
		return
	}
	s.floor[backend] = incarnation
	for e := range s.entries {
		if e.Backend == backend && e.Incarnation < incarnation {
			delete(s.entries, e)
		}
	}
}

// Floor is the newest incarnation learned for backend. An unknown backend is 0.
func (s *Index) Floor(backend string) uint64 {
	return s.floor[backend]
}

// Add records that this replica now sees the entry. Each stored call gets its own dot.
// An incarnation older than the one already learned is ignored and does not move the clock.
func (s *Index) Add(e Entry) {
	if e.Incarnation < s.floor[e.Backend] {
		return
	}
	if e.Incarnation > s.floor[e.Backend] {
		s.Learn(e.Backend, e.Incarnation)
	}
	s.clock[s.id]++
	d := dot{replica: s.id, counter: s.clock[s.id]}
	if s.entries[e] == nil {
		s.entries[e] = map[dot]struct{}{}
	}
	s.entries[e][d] = struct{}{}
}

// Remove drops the dots of e that this replica can see. The clock stays, so those dots are not stored as tombstones.
func (s *Index) Remove(e Entry) {
	delete(s.entries, e)
}

// Merge returns the join of s and other without changing either one.
// A dot covered by one clock but missing from that replica's set is a removal.
func (s *Index) Merge(other *Index) *Index {
	out := New(s.id)
	for replica, n := range s.clock {
		out.clock[replica] = n
	}
	for replica, n := range other.clock {
		if n > out.clock[replica] {
			out.clock[replica] = n
		}
	}
	for backend, n := range s.floor {
		out.floor[backend] = n
	}
	for backend, n := range other.floor {
		if n > out.floor[backend] {
			out.floor[backend] = n
		}
	}

	seen := map[Entry]struct{}{}
	for e := range s.entries {
		seen[e] = struct{}{}
	}
	for e := range other.entries {
		seen[e] = struct{}{}
	}
	for e := range seen {
		dots := map[dot]struct{}{}
		for d := range s.entries[e] {
			dots[d] = struct{}{}
		}
		for d := range other.entries[e] {
			dots[d] = struct{}{}
		}
		for d := range dots {
			if s.observedMissing(e, d) || other.observedMissing(e, d) {
				delete(dots, d)
			}
		}
		if len(dots) == 0 || e.Incarnation < out.floor[e.Backend] {
			continue
		}
		out.entries[e] = dots
	}
	return out
}

// Delta returns the dots in s that peer's clock does not cover.
// A removed dot is absent. Dots the peer already saw are left out, even if s has since removed them.
func (s *Index) Delta(peer *Index) *Index {
	out := New(s.id)
	for e, dots := range s.entries {
		for d := range dots {
			if peer.clock[d.replica] >= d.counter {
				continue
			}
			if out.entries[e] == nil {
				out.entries[e] = map[dot]struct{}{}
			}
			out.entries[e][d] = struct{}{}
			if d.counter > out.clock[d.replica] {
				out.clock[d.replica] = d.counter
			}
		}
	}
	return out
}

// Exchange gives each replica the other's unseen dots.
// An empty replica matches the other's live entries after this one round.
func Exchange(a, b *Index) (*Index, *Index) {
	return a.Merge(b.offer(a)), b.Merge(a.offer(b))
}

// offer is the delta plus live dots a newer counter would otherwise cover.
// Merge treats a covered missing dot as a removal, so an older dot both sides still store has to travel with the newer one.
func (s *Index) offer(peer *Index) *Index {
	out := s.Delta(peer)
	covered := map[string]uint64{}
	for replica, n := range out.clock {
		covered[replica] = n
	}
	for e, dots := range s.entries {
		for d := range dots {
			if covered[d.replica] < d.counter {
				continue
			}
			if out.entries[e] == nil {
				out.entries[e] = map[dot]struct{}{}
			}
			out.entries[e][d] = struct{}{}
		}
	}
	return out
}

// Contains reports whether e still has at least one add in effect.
func (s *Index) Contains(e Entry) bool {
	return len(s.entries[e]) > 0
}

// Entries maps each live entry to how many adds are still in effect.
func (s *Index) Entries() map[Entry]int {
	out := make(map[Entry]int, len(s.entries))
	for e, dots := range s.entries {
		if len(dots) > 0 {
			out[e] = len(dots)
		}
	}
	return out
}

// observedMissing reports that s has already seen d and does not keep it on e.
func (s *Index) observedMissing(e Entry, d dot) bool {
	if s.clock[d.replica] < d.counter {
		return false
	}
	_, ok := s.entries[e][d]
	return !ok
}
