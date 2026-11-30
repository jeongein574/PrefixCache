package kvstore

import (
	"crypto/sha256"
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"
	"strings"

	"p3/internal/blocks"
	"p3/internal/membership"
	"p3/internal/history"
)

type Client struct {
	ring    *Ring
	copies  int
	timeout time.Duration

	lock        sync.Mutex
	connections map[string]*rpc.Client
	Dial func(addr string) (net.Conn, error) // tests use this for faults
	History *history.Recorder 
}

// NewClient talks to a fixed set of store nodes. Each block is written to two of them.
func NewClient(computers []string) *Client {
	return &Client{
		ring:        NewRing(computers, 64),
		copies:      2,
		timeout:     300 * time.Millisecond,
		connections: make(map[string]*rpc.Client),
	}
}

// Owners returns the store nodes that should hold key, primary first.
func (c *Client) Owners(key blocks.Key) []string {
	c.lock.Lock()
	ring := c.ring
	c.lock.Unlock()
	return ring.Owners(key, c.copies)
}

// swap in a new ring when store members change
func (c *Client) SetNodes(addrs []string) {
	ring := NewRing(addrs, 64)
	c.lock.Lock()
	c.ring = ring
	c.lock.Unlock()
}

// keep the ring in sync with live store members, returns a stop func
func (c *Client) Follow(m *membership.Node, every time.Duration) func() {
	stop := make(chan struct{})
	go func() {
		last := ""
		for {
			live := m.LiveWith("store")
			if key := strings.Join(live, ","); key != last {
				last = key
				c.SetNodes(live)
			}
			select {
			case <-stop:
				return
			case <-time.After(every):
			}
		}
	}()
	return func() { close(stop) }
}

// Put writes the block to every owner. It succeeds when at least one owner stores it.
func (c *Client) Put(key blocks.Key, data []byte) error {
	args := PutArgs{Key: key, Data: data, Checksum: sha256.Sum256(data)}
	saved := 0
	c.History.Add(history.Event{Op: "write", Key: key, Sum: args.Checksum})

	for _, computer := range c.Owners(key) {
		var reply PutReply
		err := c.call(computer, "Store.Put", args, &reply)
		if err == nil && reply.Saved {
			saved++
		}
	}
	c.History.Add(history.Event{Op: "put", Key: key, Sum: args.Checksum, N: saved})
	if saved == 0 {
		return errors.New("put failed on all owners")
	}
	return nil
}

// Get tries each owner in order and skips a reply whose bytes do not match its checksum.
func (c *Client) Get(key blocks.Key) (data []byte, found bool) {
	notFound := 0
	for _, computer := range c.Owners(key) {
		var reply GetReply
		err := c.call(computer, "Store.Get", GetArgs{Key: key}, &reply)
		if err == nil && !reply.Found {
			notFound++
		}
		if err != nil || !reply.Found {
			continue
		}
		if sha256.Sum256(reply.Data) != reply.Checksum {
			continue
		}
		c.History.Add(history.Event{Op: "get", Key: key, Sum: sha256.Sum256(reply.Data), Found: true})
		return reply.Data, true
	}
	c.History.Add(history.Event{Op: "get", Key: key, N: notFound})
	return nil, false
}

// Has reports whether any owner still has the key. It does not check the bytes.
func (c *Client) Has(key blocks.Key) bool {
	for _, computer := range c.Owners(key) {
		var reply HasReply
		err := c.call(computer, "Store.Has", HasArgs{Key: key}, &reply)
		if err == nil && reply.Found {
			return true
		}
	}
	return false
}

// # of blocks in a row from the start that are stored, stops at first gap
func (c *Client) LongestPrefix(keys []blocks.Key) int {
	count := 0
	for _, key := range keys {
		if !c.Has(key) {
			break
		}
		count++
	}
	c.History.Add(history.Event{Op: "prefix", Keys: keys, N: count})
	return count
}

// rpc with timeout (net/rpc has none, so race against a timer)
func (c *Client) call(computer, function string, args, reply interface{}) error {
	conn, err := c.connect(computer)
	if err != nil {
		return err
	}

	pending := conn.Go(function, args, reply, nil)
	select {
	case <-pending.Done:
		err = pending.Error
	case <-time.After(c.timeout):
		err = errors.New("timed out")
	}

	if err != nil {
		// Drop the connection. A late reply on a timed-out call would otherwise land on the next request.
		c.lock.Lock()
		delete(c.connections, computer)
		c.lock.Unlock()
		conn.Close()
	}
	return err
}

// reuse conn or dial a new one
func (c *Client) connect(computer string) (*rpc.Client, error) {
	c.lock.Lock()
	defer c.lock.Unlock()

	if conn, ok := c.connections[computer]; ok {
		return conn, nil
	}
	dial := c.Dial
	if dial == nil {
		dial = func(addr string) (net.Conn, error) { return net.Dial("tcp", addr) }
	}
	raw, err := dial(computer)
	if err != nil {
		return nil, err
	}
	conn := rpc.NewClient(raw)
	c.connections[computer] = conn
	return conn, nil
}

