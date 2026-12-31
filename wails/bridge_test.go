package wails

import (
	"sync"
	"testing"
	"time"
)

type testClient struct {
	done      chan struct{}
	released  chan struct{}
	lossOnce  sync.Once
	closeOnce sync.Once
}

func (c *testClient) Done() <-chan struct{} { return c.done }
func (c *testClient) lose()                 { c.lossOnce.Do(func() { close(c.done) }) }
func (c *testClient) Close() {
	c.lose()
	c.closeOnce.Do(func() { close(c.released) })
}

func TestConnectionGenerations(t *testing.T) {
	var bridge Bridge[*testClient]
	offline := make(chan uint64, 2)
	start := func() uint64 {
		id, err := bridge.Connect(func(uint64) (*testClient, error) {
			return &testClient{done: make(chan struct{}), released: make(chan struct{})}, nil
		}, func(g uint64) { offline <- g })
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	start()
	old, _ := bridge.Current()
	second := start()
	next, _ := bridge.Current()
	if next == old {
		t.Fatal("connection carried over into the next generation")
	}
	select {
	case <-old.released:
	default:
		t.Fatal("old connection was not closed before replacement")
	}
	next.lose()
	select {
	case id := <-offline:
		if id != second {
			t.Fatal("stale disconnect", id)
		}
	case <-time.After(time.Second):
		t.Fatal("disconnect timeout")
	}
	if _, err := bridge.Current(); err == nil {
		t.Fatal("disconnected client")
	}
	select {
	case <-next.released:
	default:
		t.Fatal("bridge did not release the disconnected client")
	}
}

func TestReplacedDialCannotPublish(t *testing.T) {
	var bridge Bridge[*testClient]
	first := &testClient{done: make(chan struct{}), released: make(chan struct{})}
	started, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := bridge.Connect(func(uint64) (*testClient, error) {
			close(started)
			<-release
			return first, nil
		}, nil)
		result <- err
	}()
	<-started
	defer bridge.Close()
	second := &testClient{done: make(chan struct{}), released: make(chan struct{})}
	_, err := bridge.Connect(func(uint64) (*testClient, error) { return second, nil }, nil)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-result; err == nil {
		t.Fatal("reported success for superseded connection")
	}
	if got, err := bridge.Current(); err != nil || got != second {
		t.Fatal("late dial replaced the active connection")
	}
	select {
	case <-first.released:
	default:
		t.Fatal("unpublished connection leaked")
	}
}
