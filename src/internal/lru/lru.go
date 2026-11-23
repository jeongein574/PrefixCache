// lru cache: when byte limit reached, throw out the blow that was used least recently
// - map to find block by key
// - list to keep blocks in order of use, if over limit, remove from back

package lru

import (
	"container/list"
	"crypto/sha256"
	"sync"

	"p3/internal/blocks"
)

type item struct { // a block in the cache
	key      blocks.Key
	data     []byte
	checksum [32]byte
}

type Cache struct {
	lock      sync.Mutex
	maxBytes  int64
	usedBytes int64
	order     *list.List // front = newest, back = oldest
	byKey     map[blocks.Key]*list.Element

	OnEvict func(key blocks.Key) // called when a block is evicted from the cache
}

// New returns an empty cache that evicts once another insert would pass maxBytes.
func New(maxBytes int64) *Cache {
	return &Cache{
		maxBytes: maxBytes,
		order:    list.New(),
		byKey:    make(map[blocks.Key]*list.Element),
	}
}

// Add inserts data, evicting least-recently-used blocks until it fits.
// A key that is already cached is only moved to the front; its bytes stay as they are.
func (c *Cache) Add(key blocks.Key, data []byte) bool {
	c.lock.Lock()
	defer c.lock.Unlock()

	size := int64(len(data))
	if size > c.maxBytes {
		return false
	}

	if spot, found := c.byKey[key]; found {
		c.order.MoveToFront(spot)
		return true
	}

	// throw out the lru blocks
	for c.usedBytes+size > c.maxBytes {
		oldest := c.order.Back()
		old := oldest.Value.(*item)
		c.order.Remove(oldest)
		delete(c.byKey, old.key)
		c.usedBytes -= int64(len(old.data))
		if c.OnEvict != nil {
			c.OnEvict(old.key)
		}
	}

	// put the new block at the front
	newItem := &item{key: key, data: data, checksum: sha256.Sum256(data)}
	c.byKey[key] = c.order.PushFront(newItem)
	c.usedBytes += size
	return true
}

// Get returns the block and the checksum stored with it, and marks the block most recently used.
func (c *Cache) Get(key blocks.Key) (data []byte, checksum [32]byte, found bool) {
	c.lock.Lock()
	defer c.lock.Unlock()

	spot, found := c.byKey[key]
	if !found {
		return nil, checksum, false
	}
	c.order.MoveToFront(spot)
	it := spot.Value.(*item)
	return it.data, it.checksum, true
}

// Has reports whether key is cached. It does not change recency.
func (c *Cache) Has(key blocks.Key) bool {
	c.lock.Lock()
	defer c.lock.Unlock()
	_, found := c.byKey[key]
	return found
}

// UsedBytes is the total size of blocks currently stored.
func (c *Cache) UsedBytes() int64 {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.usedBytes
}

// pretends the data got corrupted for testing (byte flipped, keep checksum)
func (c *Cache) Damage(key blocks.Key) {
	c.lock.Lock()
	defer c.lock.Unlock()
	if spot, found := c.byKey[key]; found {
		it := spot.Value.(*item)
		broken := append([]byte{}, it.data...)
		broken[0] ^= 0xff
		it.data = broken
	}
}

// all keys, newest first
func (c *Cache) Keys() []blocks.Key {
	c.lock.Lock()
	defer c.lock.Unlock()
	var keys []blocks.Key
	for e := c.order.Front(); e != nil; e = e.Next() {
		keys = append(keys, e.Value.(*item).key)
	}
	return keys
}

// remove a block that moved to another node (not an eviction, so no OnEvict)
func (c *Cache) Remove(key blocks.Key) {
	c.lock.Lock()
	defer c.lock.Unlock()
	if e, ok := c.byKey[key]; ok {
		c.order.Remove(e)
		delete(c.byKey, key)
		c.usedBytes -= int64(len(e.Value.(*item).data))
	}
}