// lru cache: when byte limit reached, throw out the blow that was used least recently
// - map to find block by key
// - list to keep blocks in order of use, if over limit, remove from back

package lru

import (
	"container/list"
	"crypto/sha256"
	"sync"

	"prefixcache/blockkey"
)

type item struct { // a block in the cache
	key      blockkey.Key
	data     []byte
	checksum [32]byte 
}

type Cache struct {
	lock      sync.Mutex 
	maxBytes  int64
	usedBytes int64
	order     *list.List // front = newest, back = oldest
	byKey     map[blockkey.Key]*list.Element

	OnEvict   func(key blockkey.Key) // called when a block is evicted from the cache
}

func New(maxBytes int64) *Cache {
	return &Cache{
		maxBytes: maxBytes,
		order:    list.New(),
		byKey:    make(map[blockkey.Key]*list.Element),
	}
}

func (c *Cache) Add(key blockkey.Key, data []byte) bool {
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

func (c *Cache) Get(key blockkey.Key) (data []byte, checksum [32]byte, found bool) {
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

func (c *Cache) Has(key blockkey.Key) bool {
	c.lock.Lock()
	defer c.lock.Unlock()
	_, found := c.byKey[key]
	return found
}

func (c *Cache) UsedBytes() int64 {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.usedBytes
}

// pretends the data got corrupted for testing (byte flipped, keep checksum)
func (c *Cache) Damage(key blockkey.Key) {
	c.lock.Lock()
	defer c.lock.Unlock()
	if spot, found := c.byKey[key]; found {
		it := spot.Value.(*item)
		broken := append([]byte{}, it.data...)
		broken[0] ^= 0xff
		it.data = broken
	}
}
