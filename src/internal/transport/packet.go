// udp wrapper for swim and gossip
// drops and partitions are silent like real udp

package transport

import (
	"net"
	"time"
)

func (f *Faults) ListenPacket(addr string) (net.PacketConn, error) {
	c, err := net.ListenPacket("udp", addr)
	if err != nil {
		return nil, err
	}
	return &packetConn{PacketConn: c, f: f}, nil
}

type packetConn struct {
	net.PacketConn
	f *Faults
}

func (c *packetConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if err := c.f.before(addr.String(), len(p)); err != nil {
		return len(p), nil 
	}

	c.f.mu.Lock()
	dup := c.f.dupRate > 0 && c.f.rng.Float64() < c.f.dupRate
	var hold time.Duration
	if c.f.reorderRate > 0 && c.f.reorderDelay > 0 && c.f.rng.Float64() < c.f.reorderRate {
		hold = time.Duration(c.f.rng.Int63n(int64(c.f.reorderDelay)))
	}
	c.f.mu.Unlock()

	msg := append([]byte(nil), p...) 
	send := func() { c.PacketConn.WriteTo(msg, addr) }
	if hold > 0 {
		go func() { time.Sleep(hold); send() }()
	} else {
		send()
	}
	if dup {
		send()
	}
	return len(p), nil
}

func (c *packetConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		n, from, err := c.PacketConn.ReadFrom(p)
		if err != nil || !c.f.isCut(from.String()) {
			return n, from, err
		}
	}
}