// store node (holds blocks in RAM, serves Put/Get/Has over net/rpc)

package kvstore

import (
	"crypto/sha256"
	"net"
	"net/rpc"
	"sync"
	"strings"
	"sync/atomic"
	"time"

	"p3/internal/blocks"
	"p3/internal/lru"
	"p3/internal/membership"
)

// rpc args/replies

type PutArgs struct {
	Key      blocks.Key
	Data     []byte
	Checksum [32]byte
}
type PutReply struct{ Saved bool }

type GetArgs struct{ Key blocks.Key }
type GetReply struct {
	Found    bool
	Data     []byte
	Checksum [32]byte
}

type HasArgs struct{ Key blocks.Key }
type HasReply struct{ Found bool }

// rpc handlers, registered as Store
type StoreService struct {
	cache *lru.Cache
}

// Put stores the block only when the checksum matches the bytes. A mismatch is a refused write, not an RPC error.
func (s *StoreService) Put(args PutArgs, reply *PutReply) error {
	if sha256.Sum256(args.Data) != args.Checksum {
		reply.Saved = false
		return nil
	}
	reply.Saved = s.cache.Add(args.Key, args.Data)
	return nil
}

// Get returns the cached block and the checksum that was stored with it.
func (s *StoreService) Get(args GetArgs, reply *GetReply) error {
	reply.Data, reply.Checksum, reply.Found = s.cache.Get(args.Key)
	return nil
}

// Has reports whether this node still has the key in its cache.
func (s *StoreService) Has(args HasArgs, reply *HasReply) error {
	reply.Found = s.cache.Has(args.Key)
	return nil
}

type Node struct {
	Addr     string
	Cache    *lru.Cache
	listener net.Listener

	lock        sync.Mutex
	connections []net.Conn
	stopped     bool

	member *membership.Node 
	peers  *Client       
	moved  atomic.Int64
	done   chan struct{}
}

// StartNode listens on addr (use port 0 to pick a free port) and serves Store over RPC.
func StartNode(addr string, maxBytes int64) (*Node, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	node := &Node{
		Addr:     listener.Addr().String(),
		Cache:    lru.New(maxBytes),
		listener: listener,
		peers:    NewClient(nil),
		done:     make(chan struct{}),
	}

	server := rpc.NewServer()
	server.RegisterName("Store", &StoreService{cache: node.Cache})

	// accept loop, one goroutine per conn
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			node.lock.Lock()
			node.connections = append(node.connections, conn)
			node.lock.Unlock()
			go server.ServeConn(conn)
		}
	}()
	return node, nil
}

// fake crash, close listener + all conns
func (n *Node) Stop() {
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.stopped {
		return
	}
	n.stopped = true

	close(n.done)
	if n.member != nil {
		n.member.Stop()
	}

	n.listener.Close()
	for _, conn := range n.connections {
		conn.Close()
	}
}

// join swim on the same port (udp) and rebalance when store members change
func (n *Node) JoinCluster(seeds []string, cfg membership.Config) error {
	cfg.Role = "store"
	m, err := membership.Start(n.Addr, seeds, cfg)
	if err != nil {
		return err
	}
	n.lock.Lock()
	n.member = m
	n.lock.Unlock()

	go func() {
		last := ""
		for {
			live := m.LiveWith("store")
			if key := strings.Join(live, ","); key != last {
				last = key
				n.Rebalance(live)
			}
			select {
			case <-n.done:
				return
			case <-time.After(cfg.Period):
			}
		}
	}()
	return nil
}

// push blocks to new owners and drop ones we no longer own
func (n *Node) Rebalance(addrs []string) {
	ring := NewRing(addrs, 64)
	for _, k := range n.Cache.Keys() {
		data, sum, ok := n.Cache.Get(k)
		if !ok {
			continue
		}
		owners := ring.Owners(k, 2)
		allHaveIt := true
		for _, o := range owners {
			if o == n.Addr {
				continue
			}
			var has HasReply
			if n.peers.call(o, "Store.Has", HasArgs{Key: k}, &has) != nil {
				allHaveIt = false
				continue
			}
			if has.Found {
				continue
			}
			var put PutReply
			if n.peers.call(o, "Store.Put", PutArgs{Key: k, Data: data, Checksum: sum}, &put) == nil && put.Saved {
				n.moved.Add(1)
			} else {
				allHaveIt = false
			}
		}
		if allHaveIt && !contains(owners, n.Addr) {
			n.Cache.Remove(k)
		}
	}
}

// copies this node pushed while rebalancing
func (n *Node) Moved() int64 { return n.moved.Load() }