package tunnel

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
)

func TestSessionStreamsMultiplexed(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	const n = 3
	dialStreams := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		s, err := dialSess.OpenStream(ctx)
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		dialStreams = append(dialStreams, s)
	}
	acceptStreams := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		s, err := acceptSess.AcceptStream(ctx)
		if err != nil {
			t.Fatalf("accept stream %d: %v", i, err)
		}
		acceptStreams = append(acceptStreams, s)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			_ = dialStreams[i].Close()
			_ = acceptStreams[i].Close()
		}
	})

	for i := 0; i < n; i++ {
		_ = dialStreams[i].SetDeadline(time.Now().Add(2 * time.Second))
		_ = acceptStreams[i].SetDeadline(time.Now().Add(2 * time.Second))
	}

	for i := 0; i < n; i++ {
		msg := []byte{byte('a' + i)}
		msg = append(msg, bytes.Repeat([]byte{byte('0' + i)}, i+1)...)
		if _, err := dialStreams[i].Write(msg); err != nil {
			t.Fatalf("dial write stream %d: %v", i, err)
		}
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(acceptStreams[i], got); err != nil {
			t.Fatalf("accept read stream %d: %v", i, err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("stream %d read = %q, want %q", i, got, msg)
		}

		reply := []byte{byte('A' + i)}
		if _, err := acceptStreams[i].Write(reply); err != nil {
			t.Fatalf("accept write stream %d: %v", i, err)
		}
		rgot := make([]byte, len(reply))
		if _, err := io.ReadFull(dialStreams[i], rgot); err != nil {
			t.Fatalf("dial read stream %d: %v", i, err)
		}
		if !bytes.Equal(rgot, reply) {
			t.Fatalf("stream %d reply = %q, want %q", i, rgot, reply)
		}
	}
}

func TestSessionStreamCloseWrite(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	_ = dialStream.SetDeadline(time.Now().Add(3 * time.Second))
	_ = acceptStream.SetDeadline(time.Now().Add(3 * time.Second))

	closeWriter, ok := dialStream.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("dial stream does not support CloseWrite")
	}
	if _, err := dialStream.Write([]byte("request")); err != nil {
		t.Fatalf("dial write: %v", err)
	}
	if err := closeWriter.CloseWrite(); err != nil {
		t.Fatalf("dial CloseWrite: %v", err)
	}
	got, err := io.ReadAll(acceptStream)
	if err != nil {
		t.Fatalf("accept read after half-close: %v", err)
	}
	if string(got) != "request" {
		t.Fatalf("accept read = %q, want request", got)
	}

	if _, err := acceptStream.Write([]byte("response")); err != nil {
		t.Fatalf("accept write after peer half-close: %v", err)
	}
	reply := make([]byte, len("response"))
	if _, err := io.ReadFull(dialStream, reply); err != nil {
		t.Fatalf("dial read response: %v", err)
	}
	if string(reply) != "response" {
		t.Fatalf("dial read = %q, want response", reply)
	}
}

func TestSessionControlOverRelay(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	offer := []byte(`{"sdp":"offer-sdp"}`)
	if err := dialSess.SendControl(ctx, "offer", offer); err != nil {
		t.Fatalf("send offer: %v", err)
	}
	typ, payload, err := acceptSess.RecvControl(ctx)
	if err != nil {
		t.Fatalf("recv offer: %v", err)
	}
	if typ != "offer" || !bytes.Equal(payload, offer) {
		t.Fatalf("got control %q %s, want offer %s", typ, payload, offer)
	}

	answer := []byte(`{"sdp":"answer-sdp"}`)
	if err := acceptSess.SendControl(ctx, "answer", answer); err != nil {
		t.Fatalf("send answer: %v", err)
	}
	typ, payload, err = dialSess.RecvControl(ctx)
	if err != nil {
		t.Fatalf("recv answer: %v", err)
	}
	if typ != "answer" || !bytes.Equal(payload, answer) {
		t.Fatalf("got control %q %s, want answer %s", typ, payload, answer)
	}
}

type framedMessage struct {
	data []byte
	text bool
}

type framedState struct {
	once   sync.Once
	closed chan struct{}
}

type framedCarrier struct {
	in       chan framedMessage
	out      chan framedMessage
	state    *framedState
	textSent atomic.Uint64
}

func newFramedPair(buffer int) (*framedCarrier, *framedCarrier) {
	if buffer < 1 {
		buffer = 1
	}
	state := &framedState{closed: make(chan struct{})}
	a2b := make(chan framedMessage, buffer)
	b2a := make(chan framedMessage, buffer)
	return &framedCarrier{in: b2a, out: a2b, state: state},
		&framedCarrier{in: a2b, out: b2a, state: state}
}

func (c *framedCarrier) ReadFrame(ctx context.Context) ([]byte, error) {
	frame, _, err := c.ReadFrames(ctx)
	return frame, err
}

func (c *framedCarrier) ReadFrames(ctx context.Context) ([]byte, bool, error) {
	select {
	case <-c.state.closed:
		return nil, false, carrier.ErrClosed
	default:
	}
	select {
	case <-c.state.closed:
		return nil, false, carrier.ErrClosed
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case msg := <-c.in:
		return msg.data, msg.text, nil
	}
}

func (c *framedCarrier) WriteFrame(ctx context.Context, frame []byte) error {
	return c.write(ctx, frame, false)
}

func (c *framedCarrier) WriteTextFrame(ctx context.Context, frame []byte) error {
	c.textSent.Add(1)
	return c.write(ctx, frame, true)
}

func (c *framedCarrier) write(ctx context.Context, frame []byte, text bool) error {
	select {
	case <-c.state.closed:
		return carrier.ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cp := append([]byte(nil), frame...)
	select {
	case <-c.state.closed:
		return carrier.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case c.out <- framedMessage{data: cp, text: text}:
		return nil
	}
}

func (c *framedCarrier) Close() error {
	c.state.once.Do(func() { close(c.state.closed) })
	return nil
}

func TestSessionControlUsesTextFrame(t *testing.T) {
	hostC, visitorC := newFramedPair(64)
	dialSess, acceptSess := newSessionPairWith(t, hostC, visitorC)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	offer := []byte(`{"sdp":"secret-sdp"}`)
	if err := dialSess.SendControl(ctx, "offer", offer); err != nil {
		t.Fatalf("send offer: %v", err)
	}
	typ, payload, err := acceptSess.RecvControl(ctx)
	if err != nil {
		t.Fatalf("recv offer: %v", err)
	}
	if typ != "offer" || !bytes.Equal(payload, offer) {
		t.Fatalf("got control %q %s, want offer %s", typ, payload, offer)
	}
	if visitorC.textSent.Load() == 0 {
		t.Fatal("control message was not sent as a text frame")
	}
}
