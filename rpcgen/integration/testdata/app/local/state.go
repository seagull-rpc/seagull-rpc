package local

import (
	"sync"
	"sync/atomic"
)

var Created atomic.Int32

type State struct {
	mu     sync.Mutex
	values map[string]int
}

func NewState() *State { Created.Add(1); return &State{values: map[string]int{}} }
func (s *State) Increment() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values["local"]++
	return s.values["local"]
}
