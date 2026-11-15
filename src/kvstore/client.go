package kvstore

import (
	"crypto/sha256"
	"errors"
	"net/rpc"
	"sync"
	"time"

	"prefixcache/blockkey"
)

type Client struct {
	ring    *Ring
	copies  int       
	timeout time.Duration 

	lock        sync.Mutex
	connections map[string]*rpc.Client 
}

// fixed membership for sprint 1
func NewClient(computers []string) *Client {
	return &Client{
		ring:        NewRing(computers, 64),
		copies:      2,
		timeout:     300 * time.Millisecond,
		connections: make(map[string]*rpc.Client),
	}
}

func (c *Client) Owners(key blockkey.Key) []string {
	return c.ring.Owners(key, c.copies)
}

// error only if no owner saved it
func (c *Client) Put(key blockkey.Key, data []byte) error {
	args := PutArgs{Key: key, Data: data, Checksum: sha256.Sum256(data)}
	saved := false

	for _, computer := range c.Owners(key) {
		var reply PutReply
		err := c.call(computer, "Store.Put", args, &reply)
		if err == nil && reply.Saved {
			saved = true
		}
	}
	if !saved {
		return errors.New("put failed on all owners")
	}
	return nil
}

func (c *Client) Get(key blockkey.Key) (data []byte, found bool) {
	for _, computer := range c.Owners(key) {
		var reply GetReply
		err := c.call(computer, "Store.Get", GetArgs{Key: key}, &reply)
		if err != nil || !reply.Found {
			continue
		}
		if sha256.Sum256(reply.Data) != reply.Checksum {
			continue 
		}
		return reply.Data, true
	}
	return nil, false
}

func (c *Client) Has(key blockkey.Key) bool {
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
func (c *Client) LongestPrefix(keys []blockkey.Key) int {
	count := 0
	for _, key := range keys {
		if !c.Has(key) {
			break
		}
		count++
	}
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
	conn, err := rpc.Dial("tcp", computer)
	if err != nil {
		return nil, err
	}
	c.connections[computer] = conn
	return conn, nil
}