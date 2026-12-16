package carrier

import (
	"context"
	"sync"
	"sync/atomic"
)

// MemoryPair is a pair of connected in-memory carriers for tests.
type MemoryPair struct {
	A, B *MemoryCarrier
}

type memoryState struct {
	once   sync.Once
	closed chan struct{}
}

func (s *memoryState) close() {
	s.once.Do(func() { close(s.closed) })
}

// NewMemoryPair connects two carriers with buffered frame queues. Closing
// either side closes both, mirroring a broken socket.
func NewMemoryPair(buffer int) *MemoryPair {
	if buffer < 1 {
		buffer = 1
	}
	state := &memoryState{closed: make(chan struct{})}
	a2b := make(chan []byte, buffer)
	b2a := make(chan []byte, buffer)
	return &MemoryPair{
		A: &MemoryCarrier{in: b2a, out: a2b, state: state},
		B: &MemoryCarrier{in: a2b, out: b2a, state: state},
	}
}

// MemoryCarrier is one end of an in-memory Carrier pair.
type MemoryCarrier struct {
	in      chan []byte
	out     chan []byte
	state   *memoryState
	written atomic.Uint64
}

func (c *MemoryCarrier) ReadFrame(ctx context.Context) ([]byte, error) {
	select {
	case <-c.state.closed:
		return nil, ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-c.state.closed:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case frame := <-c.in:
		return frame, nil
	}
}

func (c *MemoryCarrier) WriteFrame(ctx context.Context, frame []byte) error {
	select {
	case <-c.state.closed:
		return ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cp := append([]byte(nil), frame...)
	select {
	case <-c.state.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case c.out <- cp:
		c.written.Add(uint64(len(cp)))
		return nil
	}
}

func (c *MemoryCarrier) Close() error {
	c.state.close()
	return nil
}

// BytesWritten reports how many frame bytes were written through this carrier.
func (c *MemoryCarrier) BytesWritten() uint64 {
	return c.written.Load()
}

var _ Carrier = (*MemoryCarrier)(nil)
