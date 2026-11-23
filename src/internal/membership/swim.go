// swim failure detector with indirect probes, suspicion, and piggybacked membership

package membership

import (
	"encoding/json"
	"math/rand"
	"net"
	"sort"
	"sync"
	"time"

	"p3/internal/transport"
)

type Config struct {
	Period         time.Duration
	PingTimeout    time.Duration
	SuspectTimeout time.Duration
	IndirectK      int // members asked to probe on our behalf
	Role           string

	Faults   *transport.Faults // nil uses plain UDP
	OnChange func(Member)      // invoked every membership update
}

func DefaultConfig() Config {
	return Config{
		Period:         200 * time.Millisecond,
		PingTimeout:    50 * time.Millisecond,
		SuspectTimeout: time.Second,
		IndirectK:      2,
	}
}

type msg struct {
	Type    string
	Seq     uint64
	From    string
	Target  string // only for pingreq
	Members []Member
}

type Node struct {
	cfg  Config
	conn net.PacketConn
	addr string

	mu          sync.Mutex
	members     map[string]Member
	suspectedAt map[string]time.Time
	acks        map[uint64]chan struct{}
	seq         uint64
	rng         *rand.Rand

	stop chan struct{}
}

// seeds are nodes we know about at start
func Start(addr string, seeds []string, cfg Config) (*Node, error) {
	var conn net.PacketConn
	var err error
	if cfg.Faults != nil {
		conn, err = cfg.Faults.ListenPacket(addr)
	} else {
		conn, err = net.ListenPacket("udp", addr)
	}
	if err != nil {
		return nil, err
	}

	n := &Node{
		cfg:         cfg,
		conn:        conn,
		addr:        conn.LocalAddr().String(),
		members:     map[string]Member{},
		suspectedAt: map[string]time.Time{},
		acks:        map[uint64]chan struct{}{},
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
		stop:        make(chan struct{}),
	}
	// incarnation is the start time so a restarted node always gets a higher one
	n.members[n.addr] = Member{n.addr, uint64(time.Now().UnixNano()), Alive, cfg.Role}
	for _, s := range seeds {
		if s != n.addr {
			n.members[s] = Member{Addr: s, State: Alive}
		}
	}

	go n.receiveLoop()
	go n.probeLoop()
	return n, nil
}

func (n *Node) Addr() string { return n.addr }

func (n *Node) Stop() {
	close(n.stop)
	n.conn.Close()
}

// all members including dead ones
func (n *Node) Members() []Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []Member
	for _, m := range n.members {
		out = append(out, m)
	}
	return out
}

// members that are not dead, suspect still counts as alive
func (n *Node) Live() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for a, m := range n.members {
		if m.State != Dead {
			out = append(out, a)
		}
	}
	return out
}

// live members with the given role, sorted
func (n *Node) LiveWith(role string) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for a, m := range n.members {
		if m.State != Dead && m.Role == role {
			out = append(out, a)
		}
	}
	sort.Strings(out)
	return out
}

func (n *Node) receiveLoop() {
	buf := make([]byte, 64*1024)
	for {
		size, from, err := n.conn.ReadFrom(buf)
		if err != nil {
			return
		}
		var m msg
		if json.Unmarshal(buf[:size], &m) != nil {
			continue
		}
		n.mergeAll(m.Members)

		switch m.Type {
		case "ping":
			n.send(from.String(), msg{Type: "ack", Seq: m.Seq})
		case "ack":
			n.mu.Lock()
			ch := n.acks[m.Seq]
			n.mu.Unlock()
			if ch != nil {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		case "pingreq":
			go func(target, requester string, seq uint64) {
				if n.ping(target, n.cfg.PingTimeout) {
					n.send(requester, msg{Type: "ack", Seq: seq})
				}
			}(m.Target, from.String(), m.Seq)
		}
	}
}

func (n *Node) probeLoop() {
	for {
		select {
		case <-n.stop:
			return
		default:
		}
		start := time.Now()
		if target := n.pickTarget(); target != "" {
			n.probe(target)
		}
		n.checkSuspects()
		time.Sleep(n.cfg.Period - time.Since(start))
	}
}

func (n *Node) probe(target string) {
	if n.ping(target, n.cfg.PingTimeout) {
		return
	}
	// no ack so ask k others and wait out the period
	seq, ch := n.newAck()
	defer n.dropAck(seq)
	for _, h := range n.pickHelpers(target) {
		n.send(h, msg{Type: "pingreq", Seq: seq, Target: target})
	}
	select {
	case <-ch:
	case <-time.After(n.cfg.Period - n.cfg.PingTimeout):
		n.markSuspect(target)
	case <-n.stop:
	}
}

func (n *Node) ping(target string, timeout time.Duration) bool {
	seq, ch := n.newAck()
	defer n.dropAck(seq)
	n.send(target, msg{Type: "ping", Seq: seq})
	select {
	case <-ch:
		return true
	case <-time.After(timeout):
		return false
	}
}

// random member other than us, includes dead ones so healed nodes come back
func (n *Node) pickTarget() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var all []string
	for a := range n.members {
		if a != n.addr {
			all = append(all, a)
		}
	}
	if len(all) == 0 {
		return ""
	}
	return all[n.rng.Intn(len(all))]
}

func (n *Node) pickHelpers(target string) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var ok []string
	for a, m := range n.members {
		if a != n.addr && a != target && m.State == Alive {
			ok = append(ok, a)
		}
	}
	n.rng.Shuffle(len(ok), func(i, j int) { ok[i], ok[j] = ok[j], ok[i] })
	if len(ok) > n.cfg.IndirectK {
		ok = ok[:n.cfg.IndirectK]
	}
	return ok
}

func (n *Node) markSuspect(addr string) {
	n.mu.Lock()
	m, ok := n.members[addr]
	n.mu.Unlock()
	if ok && m.State == Alive {
		m.State = Suspect
		n.mergeAll([]Member{m})
	}
}

func (n *Node) checkSuspects() {
	n.mu.Lock()
	var dead []Member
	for a, t := range n.suspectedAt {
		m := n.members[a]
		if m.State == Suspect && time.Since(t) > n.cfg.SuspectTimeout {
			m.State = Dead
			dead = append(dead, m)
		}
	}
	n.mu.Unlock()
	n.mergeAll(dead)
}

// apply updates and refute if someone says we are suspect or dead
func (n *Node) mergeAll(updates []Member) {
	var changed []Member
	n.mu.Lock()
	for _, u := range updates {
		if u.Addr == n.addr {
			me := n.members[n.addr]
			if u.State != Alive && u.Incarnation >= me.Incarnation {
				me.Incarnation = u.Incarnation + 1
				n.members[n.addr] = me
			}
			continue
		}
		cur, ok := n.members[u.Addr]
		if ok && !newer(cur, u) {
			continue
		}
		n.members[u.Addr] = u
		if u.State == Suspect {
			n.suspectedAt[u.Addr] = time.Now()
		} else {
			delete(n.suspectedAt, u.Addr)
		}
		changed = append(changed, u)
	}
	n.mu.Unlock()

	if n.cfg.OnChange != nil {
		for _, m := range changed {
			n.cfg.OnChange(m)
		}
	}
}

func (n *Node) send(to string, m msg) {
	addr, err := net.ResolveUDPAddr("udp", to)
	if err != nil {
		return
	}
	m.From = n.addr
	m.Members = n.Members()
	b, _ := json.Marshal(m)
	n.conn.WriteTo(b, addr)
}

func (n *Node) newAck() (uint64, chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seq++
	ch := make(chan struct{}, 1)
	n.acks[n.seq] = ch
	return n.seq, ch
}

func (n *Node) dropAck(seq uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.acks, seq)
}
