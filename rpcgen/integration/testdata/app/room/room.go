package room

import (
	"context"
	"sync"
	"sync/atomic"
)

var Created atomic.Int32

type Room struct {
	mu     sync.Mutex
	counts map[string]int
}

func NewRoom() *Room { Created.Add(1); return &Room{counts: map[string]int{}} }
func (r *Room) Increment(_ context.Context) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts["room"]++
	return r.counts["room"], nil
}
