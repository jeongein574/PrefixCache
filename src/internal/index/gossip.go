package index

import "p3/internal/blocks"

// GossipDot is one add carried in a gossip message.
type GossipDot struct {
	Replica string `json:"replica"`
	Counter uint64 `json:"counter"`
}

// GossipEntry is one live entry and the adds still in effect.
type GossipEntry struct {
	Backend     string      `json:"backend"`
	Incarnation uint64      `json:"incarnation"`
	Key         blocks.Key  `json:"key"`
	Dots        []GossipDot `json:"dots"`
}

// GossipView is the fragment of an index sent to another process.
type GossipView struct {
	Clock   map[string]uint64 `json:"clock"`
	Entries []GossipEntry     `json:"entries"`
}

// SetID names this replica. Call it before any Add so later dots use that name.
func (s *Index) SetID(id string) {
	s.id = id
}

// Clock is a copy of the version vector.
func (s *Index) Clock() map[string]uint64 {
	out := make(map[string]uint64, len(s.clock))
	for replica, n := range s.clock {
		out[replica] = n
	}
	return out
}

// OfferView is the offer for a peer that has already seen peerClock.
func (s *Index) OfferView(peerClock map[string]uint64) GossipView {
	peer := New("peer")
	for replica, n := range peerClock {
		peer.clock[replica] = n
	}
	return s.offer(peer).view()
}

func (s *Index) view() GossipView {
	v := GossipView{Clock: map[string]uint64{}}
	for replica, n := range s.clock {
		v.Clock[replica] = n
	}
	for e, dots := range s.entries {
		if len(dots) == 0 {
			continue
		}
		ge := GossipEntry{Backend: e.Backend, Incarnation: e.Incarnation, Key: e.Key}
		for d := range dots {
			ge.Dots = append(ge.Dots, GossipDot{Replica: d.replica, Counter: d.counter})
		}
		v.Entries = append(v.Entries, ge)
	}
	return v
}

// FromView rebuilds an index fragment so the receiver can merge it.
func FromView(id string, v GossipView) *Index {
	s := New(id)
	for replica, n := range v.Clock {
		s.clock[replica] = n
	}
	for _, ge := range v.Entries {
		e := Entry{Backend: ge.Backend, Incarnation: ge.Incarnation, Key: ge.Key}
		if s.entries[e] == nil {
			s.entries[e] = map[dot]struct{}{}
		}
		for _, d := range ge.Dots {
			s.entries[e][dot{replica: d.Replica, counter: d.Counter}] = struct{}{}
		}
	}
	return s
}
