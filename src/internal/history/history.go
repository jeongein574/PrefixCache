// history log of store and backend events, checked after a run for the K safety properties

package history

import (
	"sync"
	"time"

	"p3/internal/blocks"
)

type Event struct {
	Time  time.Time
	Op    string       // write, put, get, prefix, prefill, crash, fault
	Key   blocks.Key   // put, get
	Keys  []blocks.Key // prefix input, prefill prompt
	Sum   [32]byte     // checksum of data,  prefill output
	Found bool         // get
	N     int          // copies saved for put, result for prefix, owners that said not found for a missed get
	Node  string       // crash
}

type Recorder struct {
	mu     sync.Mutex
	events []Event
}

func (r *Recorder) Add(e Event) {
	if r == nil {
		return // recording off
	}
	e.Time = time.Now()
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *Recorder) Events() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}