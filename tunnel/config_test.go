package tunnel

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
)

func newSessionPairWithSessionConfig(t *testing.T, dialConfig, acceptConfig SessionConfig) (*Session, *Session) {
	t.Helper()
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	p := carrier.NewMemoryPair(64)

	type outcome struct {
		sess *Session
		err  error
	}
	acceptCh := make(chan outcome, 1)
	go func() {
		s, err := Accept(context.Background(), p.A, AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    TransportRelay | TransportDirect,
			HandshakeTimeout: 2 * time.Second,
			Session:          acceptConfig,
		})
		acceptCh <- outcome{sess: s, err: err}
	}()
	dialSess, err := Dial(context.Background(), p.B, DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
		Session:          dialConfig,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("accept: %v", res.err)
	}
	t.Cleanup(func() {
		_ = dialSess.Close()
		_ = res.sess.Close()
	})
	return dialSess, res.sess
}

func waitSessionDone(t *testing.T, sess *Session, timeout time.Duration) {
	t.Helper()
	select {
	case <-sess.Done():
	case <-time.After(timeout):
		t.Fatalf("session did not close within %v", timeout)
	}
}

func TestSessionIdleTimeoutClosesSession(t *testing.T) {
	dialSess, acceptSess := newSessionPairWithSessionConfig(t,
		SessionConfig{IdleTimeout: 120 * time.Millisecond, KeepAliveInterval: 20 * time.Millisecond, KeepAliveTimeout: 500 * time.Millisecond},
		SessionConfig{IdleTimeout: -1},
	)

	waitSessionDone(t, dialSess, 2*time.Second)
	if !errors.Is(dialSess.Err(), ErrIdleTimeout) {
		t.Fatalf("dial session err = %v, want ErrIdleTimeout", dialSess.Err())
	}
	waitSessionDone(t, acceptSess, 2*time.Second)
}

func TestSessionIdleTimeoutResetByStreamActivity(t *testing.T) {
	dialSess, acceptSess := newSessionPairWithSessionConfig(t,
		SessionConfig{IdleTimeout: 150 * time.Millisecond, KeepAliveInterval: 30 * time.Millisecond, KeepAliveTimeout: 500 * time.Millisecond},
		SessionConfig{IdleTimeout: -1},
	)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	_ = dialStream.SetDeadline(time.Now().Add(2 * time.Second))
	_ = acceptStream.SetDeadline(time.Now().Add(2 * time.Second))

	for i := 0; i < 6; i++ {
		time.Sleep(40 * time.Millisecond)
		if _, err := dialStream.Write([]byte{'x'}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		var b [1]byte
		if _, err := io.ReadFull(acceptStream, b[:]); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		select {
		case <-dialSess.Done():
			t.Fatal("session closed while stream had activity")
		default:
		}
	}

	waitSessionDone(t, dialSess, 2*time.Second)
	if !errors.Is(dialSess.Err(), ErrIdleTimeout) {
		t.Fatalf("dial session err = %v, want ErrIdleTimeout", dialSess.Err())
	}
}

func TestSessionPingResetsIdleTimeout(t *testing.T) {
	dialSess, _ := newSessionPairWithSessionConfig(t,
		SessionConfig{IdleTimeout: 300 * time.Millisecond, KeepAliveInterval: 20 * time.Millisecond, KeepAliveTimeout: 500 * time.Millisecond},
		SessionConfig{IdleTimeout: -1},
	)
	for i := 0; i < 5; i++ {
		time.Sleep(80 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := dialSess.Ping(ctx)
		cancel()
		if err != nil {
			t.Fatalf("ping %d: %v", i, err)
		}
		select {
		case <-dialSess.Done():
			t.Fatalf("session closed while pinging: %v", dialSess.Err())
		default:
		}
	}
	waitSessionDone(t, dialSess, 2*time.Second)
	if !errors.Is(dialSess.Err(), ErrIdleTimeout) {
		t.Fatalf("dial session err = %v, want ErrIdleTimeout", dialSess.Err())
	}
}

type gateState struct {
	once   sync.Once
	closed chan struct{}
}

type gateCarrier struct {
	in      chan []byte
	out     chan []byte
	state   *gateState
	blocked *atomic.Bool
	blockCh chan struct{}
	blkOnce *sync.Once
}

func newGatePair(buffer int) (*gateCarrier, *gateCarrier, func()) {
	if buffer < 1 {
		buffer = 1
	}
	state := &gateState{closed: make(chan struct{})}
	blockCh := make(chan struct{})
	blocked := &atomic.Bool{}
	blkOnce := &sync.Once{}
	a2b := make(chan []byte, buffer)
	b2a := make(chan []byte, buffer)
	a := &gateCarrier{in: b2a, out: a2b, state: state, blocked: blocked, blockCh: blockCh, blkOnce: blkOnce}
	b := &gateCarrier{in: a2b, out: b2a, state: state, blocked: blocked, blockCh: blockCh, blkOnce: blkOnce}
	block := func() {
		blocked.Store(true)
		blkOnce.Do(func() { close(blockCh) })
	}
	return a, b, block
}

func (c *gateCarrier) ReadFrame(ctx context.Context) ([]byte, error) {
	select {
	case <-c.state.closed:
		return nil, carrier.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.blockCh:
		select {
		case <-c.state.closed:
			return nil, carrier.ErrClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case frame := <-c.in:
		return frame, nil
	}
}

func (c *gateCarrier) WriteFrame(ctx context.Context, frame []byte) error {
	if c.blocked.Load() {
		return nil
	}
	select {
	case <-c.state.closed:
		return carrier.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case c.out <- append([]byte(nil), frame...):
		return nil
	}
}

func (c *gateCarrier) Close() error {
	c.state.once.Do(func() { close(c.state.closed) })
	return nil
}

func TestSessionKeepAliveDetectsDeadCarrier(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	hostC, visitorC, block := newGatePair(64)

	type outcome struct {
		sess *Session
		err  error
	}
	acceptCh := make(chan outcome, 1)
	cfg := SessionConfig{KeepAliveInterval: 30 * time.Millisecond, KeepAliveTimeout: 80 * time.Millisecond, IdleTimeout: -1}
	go func() {
		s, err := Accept(context.Background(), hostC, AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    TransportRelay,
			HandshakeTimeout: 2 * time.Second,
			Session:          cfg,
		})
		acceptCh <- outcome{sess: s, err: err}
	}()
	dialSess, err := Dial(context.Background(), visitorC, DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
		Session:          cfg,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("accept: %v", res.err)
	}
	t.Cleanup(func() {
		_ = dialSess.Close()
		_ = res.sess.Close()
	})

	block()
	waitSessionDone(t, dialSess, 2*time.Second)
	waitSessionDone(t, res.sess, 2*time.Second)
}
