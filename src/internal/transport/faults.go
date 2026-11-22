// fault injection: drop, delay, bandwidth cap, partition, dup, reorder
// dup/reorder later with gossip (sprint 2)

package transport

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

var (
	ErrDropped     = errors.New("transport: dropped")
	ErrPartitioned = errors.New("transport: partitioned")
)

type Faults struct {
	mu       	 sync.Mutex
	rng      	 *rand.Rand
	dropRate 	 float64
	delay    	 time.Duration
	jitter   	 time.Duration
	bps          int64 // 0=no cap
	cut      	 map[string]bool
	dupRate      float64
	reorderRate  float64
	reorderDelay time.Duration
}

func New(seed int64) *Faults {
	return &Faults{rng: rand.New(rand.NewSource(seed)), cut: map[string]bool{}}
}

func (f *Faults) SetDrop(rate float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropRate = rate
}

func (f *Faults) SetDelay(delay, jitter time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay, f.jitter = delay, jitter
}

func (f *Faults) SetBandwidth(bytesPerSec int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bps = bytesPerSec
}

func (f *Faults) SetDuplicate(rate float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dupRate = rate
}

func (f *Faults) SetReorder(rate float64, maxDelay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reorderRate, f.reorderDelay = rate, maxDelay
}

func (f *Faults) Partition(addrs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, a := range addrs {
		f.cut[a] = true
	}
}

func (f *Faults) Heal(addrs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, a := range addrs {
		delete(f.cut, a)
	}
}

func (f *Faults) HealAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cut = map[string]bool{}
}

func (f *Faults) isCut(addr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cut[addr]
}

// call before sending n bytes to addr. sleeps or returns an error to fail the send
func (f *Faults) before(addr string, n int) error {
	f.mu.Lock()
	if f.cut[addr] {
		f.mu.Unlock()
		return ErrPartitioned
	}
	drop := f.dropRate > 0 && f.rng.Float64() < f.dropRate
	wait := f.delay
	if f.jitter > 0 {
		wait += time.Duration(f.rng.Int63n(int64(f.jitter)))
	}
	if f.bps > 0 {
		wait += time.Duration(int64(n) * int64(time.Second) / f.bps)
	}
	f.mu.Unlock()

	if drop {
		return ErrDropped
	}
	time.Sleep(wait)
	return nil
}