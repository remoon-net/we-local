package tunnel

import (
	"io"
	"net"
	"os"
	"sync"
	"time"
)

const (
	kcpMTU            = 1200
	kcpWindow         = 128
	kcpUpdateInterval = 10 * time.Millisecond
	maxKCPChunk       = 32 << 10
)

// messageQueue delivers complete KCP messages to the yamux connection.
type messageQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	msgs   [][]byte
	closed bool
}

func newMessageQueue() *messageQueue {
	q := &messageQueue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *messageQueue) push(msg []byte) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.msgs = append(q.msgs, msg)
	q.cond.Signal()
}

func (q *messageQueue) pushAll(msgs [][]byte) {
	if len(msgs) == 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.msgs = append(q.msgs, msgs...)
	q.cond.Broadcast()
}

func (q *messageQueue) pop(deadline time.Time) ([]byte, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		if len(q.msgs) > 0 {
			msg := q.msgs[0]
			q.msgs = q.msgs[1:]
			return msg, nil
		}
		if q.closed {
			return nil, io.EOF
		}
		if deadline.IsZero() {
			q.cond.Wait()
			continue
		}
		if !time.Now().Before(deadline) {
			return nil, os.ErrDeadlineExceeded
		}
		wait := time.Until(deadline)
		if wait > kcpUpdateInterval {
			wait = kcpUpdateInterval
		}
		timer := time.AfterFunc(wait, func() {
			q.mu.Lock()
			q.cond.Broadcast()
			q.mu.Unlock()
		})
		q.cond.Wait()
		timer.Stop()
	}
}

func (q *messageQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.cond.Broadcast()
}

// kcpConn adapts a KCP session to net.Conn for yamux.
type kcpConn struct {
	sess *Session

	readMu  sync.Mutex
	readBuf []byte

	deadlineMu    sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
}

func (c *kcpConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	if len(c.readBuf) > 0 {
		n := copy(p, c.readBuf)
		c.readBuf = c.readBuf[n:]
		c.readMu.Unlock()
		return n, nil
	}
	c.readMu.Unlock()

	c.deadlineMu.Lock()
	deadline := c.readDeadline
	c.deadlineMu.Unlock()

	msg, err := c.sess.recv.pop(deadline)
	if err != nil {
		return 0, err
	}

	c.readMu.Lock()
	defer c.readMu.Unlock()
	n := copy(p, msg)
	if n < len(msg) {
		c.readBuf = msg[n:]
	}
	return n, nil
}

func (c *kcpConn) Write(p []byte) (int, error) {
	c.deadlineMu.Lock()
	deadline := c.writeDeadline
	c.deadlineMu.Unlock()
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.sess.send(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *kcpConn) Close() error {
	if !c.sess.isClosing() {
		go c.sess.closeWithErr(io.ErrClosedPipe)
	}
	return nil
}

func (c *kcpConn) LocalAddr() net.Addr  { return netAddr("kcp") }
func (c *kcpConn) RemoteAddr() net.Addr { return netAddr("kcp") }

func (c *kcpConn) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadline = t
	c.writeDeadline = t
	return nil
}

func (c *kcpConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadline = t
	return nil
}

func (c *kcpConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.writeDeadline = t
	return nil
}

type netAddr string

func (a netAddr) Network() string { return "kcp" }
func (a netAddr) String() string  { return string(a) }
