package rpc

import "context"

// InputLane has exactly one reader. A FIN ends the upload, not the call.
// Read one frame ahead so an abrupt disconnect can still cancel a handler
// waiting for another service after EOF. A pooled lane's next request stays
// buffered until the previous response is complete. Close interrupts the read.
type InputLane struct {
	Codec
	next <-chan laneFrame
}

type laneFrame struct {
	msg Message
	err error
}

// WatchAfterFIN starts one read ahead and calls cancel if that read fails.
// The lane's single reader calls it after receiving the end of the upload.
func (l *InputLane) WatchAfterFIN(cancel context.CancelFunc) {
	next := make(chan laneFrame, 1)
	l.next = next
	go func() {
		var f laneFrame
		f.err = l.Codec.ReadMessage(&f.msg)
		if f.err != nil {
			cancel()
		}
		next <- f
	}()
}

// ReadMessage consumes the outstanding read, if any, or reads from the codec.
func (l *InputLane) ReadMessage(m *Message) error {
	if l.next == nil {
		return l.Codec.ReadMessage(m)
	}
	f := <-l.next
	l.next = nil
	*m = f.msg
	return f.err
}
