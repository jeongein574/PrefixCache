// tcp links (backend -> store rpc): wrap net.Conn
// drop = close conn 

package transport

import (
	"net"
	"time"
)

// use instead of net.Dial
func (f *Faults) Dial(addr string) (net.Conn, error) {
	if f.isCut(addr) {
		return nil, ErrPartitioned
	}
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return nil, err
	}
	return &conn{Conn: c, addr: addr, f: f}, nil
}

type conn struct {
	net.Conn
	addr string
	f    *Faults
}

func (c *conn) Write(p []byte) (int, error) {
	if err := c.f.before(c.addr, len(p)); err != nil {
		c.Conn.Close()
		return 0, err
	}
	return c.Conn.Write(p)
}

// replies count against bandwidth and partitions too
func (c *conn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.f.isCut(c.addr) {
		c.Conn.Close()
		return 0, ErrPartitioned
	}
	c.f.mu.Lock()
	bps := c.f.bps
	c.f.mu.Unlock()
	if bps > 0 && n > 0 {
		time.Sleep(time.Duration(int64(n) * int64(time.Second) / bps))
	}
	return n, err
}