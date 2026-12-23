package relay

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/tunnel"
)

func newPolicySessionPair(t *testing.T) (*tunnel.Session, *tunnel.Session) {
	t.Helper()
	host, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitor, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	p := carrier.NewMemoryPair(64)
	type result struct {
		sess *tunnel.Session
		err  error
	}
	acceptCh := make(chan result, 1)
	go func() {
		s, err := tunnel.Accept(context.Background(), p.A, tunnel.AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		})
		acceptCh <- result{sess: s, err: err}
	}()
	dialSess, err := tunnel.Dial(context.Background(), p.B, tunnel.DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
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

func overrideConnectAttempt(t *testing.T, fn func(context.Context, *tunnel.Session, bool, DirectConfig) error) {
	t.Helper()
	old := connectDirectAttempt
	connectDirectAttempt = fn
	t.Cleanup(func() { connectDirectAttempt = old })
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestRunDirectRelayOnlyNeverAttempts(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	var attempts atomic.Int32
	overrideConnectAttempt(t, func(context.Context, *tunnel.Session, bool, DirectConfig) error {
		attempts.Add(1)
		return errors.New("unexpected attempt")
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunDirect(ctx, sess, true, DirectConfig{Policy: PolicyRelayOnly})
	}()

	time.Sleep(120 * time.Millisecond)
	if n := attempts.Load(); n != 0 {
		t.Fatalf("relay_only attempts = %d, want 0", n)
	}
	select {
	case <-sess.Done():
		t.Fatal("session closed under relay_only")
	default:
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunDirect err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunDirect did not return after cancel")
	}
}

func TestRunDirectOnlyFailureClosesSession(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	boom := errors.New("boom")
	overrideConnectAttempt(t, func(context.Context, *tunnel.Session, bool, DirectConfig) error {
		return boom
	})

	err := RunDirect(context.Background(), sess, true, DirectConfig{Policy: PolicyDirectOnly})
	if !errors.Is(err, boom) {
		t.Fatalf("RunDirect err = %v, want boom", err)
	}
	select {
	case <-sess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("session did not close after direct_only failure")
	}
}

func TestRunDirectOnlyFailsWhenUnsupported(t *testing.T) {
	host, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatal(err)
	}
	visitor, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatal(err)
	}
	p := carrier.NewMemoryPair(64)
	acceptCh := make(chan *tunnel.Session, 1)
	go func() {
		s, err := tunnel.Accept(context.Background(), p.A, tunnel.AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay,
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		})
		if err == nil {
			acceptCh <- s
		}
	}()
	dialSess, err := tunnel.Dial(context.Background(), p.B, tunnel.DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	acceptSess := <-acceptCh
	t.Cleanup(func() {
		_ = dialSess.Close()
		_ = acceptSess.Close()
	})

	err = RunDirect(context.Background(), dialSess, true, DirectConfig{Policy: PolicyDirectOnly})
	if !errors.Is(err, tunnel.ErrDirectUnavail) {
		t.Fatalf("RunDirect err = %v, want ErrDirectUnavail", err)
	}
	select {
	case <-dialSess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("session did not close when direct unsupported")
	}
}

func TestRunDirectOnlyDirectLostClosesSession(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	overrideConnectAttempt(t, func(_ context.Context, s *tunnel.Session, _ bool, _ DirectConfig) error {
		direct := carrier.NewMemoryPair(4).A
		if err := s.UseDirect(direct); err != nil {
			return err
		}
		time.AfterFunc(50*time.Millisecond, func() { _ = direct.Close() })
		return nil
	})

	err := RunDirect(context.Background(), sess, true, DirectConfig{Policy: PolicyDirectOnly})
	if !errors.Is(err, ErrDirectLost) {
		t.Fatalf("RunDirect err = %v, want ErrDirectLost", err)
	}
	select {
	case <-sess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("session did not close after direct lost")
	}
}

func TestRunDirectAutoRetriesUntilSuccess(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	var attempts atomic.Int32
	overrideConnectAttempt(t, func(_ context.Context, s *tunnel.Session, _ bool, _ DirectConfig) error {
		if attempts.Add(1) < 3 {
			return errors.New("temporary failure")
		}
		return s.UseDirect(carrier.NewMemoryPair(4).A)
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunDirect(ctx, sess, true, DirectConfig{
			Policy:   PolicyAuto,
			RetryMin: 10 * time.Millisecond,
			RetryMax: 30 * time.Millisecond,
		})
	}()

	waitForCondition(t, 3*time.Second, func() bool {
		return attempts.Load() >= 3 && sess.DirectActive()
	}, "auto policy did not upgrade to direct after retries")
	select {
	case <-sess.Done():
		t.Fatal("auto policy closed session while relay still open")
	default:
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunDirect err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunDirect did not return after cancel")
	}
}

func TestRunDirectAutoRetriesAfterDirectDrop(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	var attempts atomic.Int32
	firstCh := make(chan carrier.Carrier, 1)
	overrideConnectAttempt(t, func(_ context.Context, s *tunnel.Session, _ bool, _ DirectConfig) error {
		c := carrier.NewMemoryPair(4).A
		if attempts.Add(1) == 1 {
			firstCh <- c
		}
		return s.UseDirect(c)
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunDirect(ctx, sess, true, DirectConfig{
			Policy:   PolicyAuto,
			RetryMin: 10 * time.Millisecond,
			RetryMax: 20 * time.Millisecond,
		})
	}()

	waitForCondition(t, 2*time.Second, func() bool { return sess.DirectActive() }, "direct not active")
	first := <-firstCh
	_ = first.Close()
	waitForCondition(t, 3*time.Second, func() bool {
		return attempts.Load() >= 2 && sess.DirectActive()
	}, "auto policy did not retry after direct drop")
	select {
	case <-sess.Done():
		t.Fatal("session closed while relay still open")
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunDirect did not return after cancel")
	}
}

func TestDirectDropWithClosedRelayClosesSession(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	direct := carrier.NewMemoryPair(4).A
	if err := sess.UseDirect(direct); err != nil {
		t.Fatalf("UseDirect: %v", err)
	}
	if err := sess.CloseRelay(); err != nil {
		t.Fatalf("CloseRelay: %v", err)
	}
	_ = direct.Close()
	select {
	case <-sess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("session did not close after direct dropped with relay closed")
	}
	if sess.Err() == nil || errors.Is(sess.Err(), io.EOF) {
		t.Fatalf("session err = %v, want non-nil failure", sess.Err())
	}
}

func TestSessionCloseDirectFallsBackToRelay(t *testing.T) {
	sess, _ := newPolicySessionPair(t)
	direct := carrier.NewMemoryPair(4).A
	if err := sess.UseDirect(direct); err != nil {
		t.Fatalf("UseDirect: %v", err)
	}
	if err := sess.CloseDirect(); err != nil {
		t.Fatalf("CloseDirect: %v", err)
	}
	select {
	case <-sess.Done():
		t.Fatal("session closed while relay still open")
	default:
	}
	if sess.DirectActive() {
		t.Fatal("direct still active after CloseDirect")
	}
}

func TestRunDirectOnlyBlocksRelayData(t *testing.T) {
	dialSess, acceptSess := newPolicySessionPair(t)
	streamCtx, streamCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer streamCancel()
	dialStream, err := dialSess.OpenStream(streamCtx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer dialStream.Close()
	acceptStream, err := acceptSess.AcceptStream(streamCtx)
	if err != nil {
		t.Fatalf("accept stream: %v", err)
	}
	defer acceptStream.Close()

	entered := make(chan struct{})
	overrideConnectAttempt(t, func(ctx context.Context, _ *tunnel.Session, _ bool, _ DirectConfig) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	})
	runCtx, runCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunDirect(runCtx, dialSess, true, DirectConfig{Policy: PolicyDirectOnly})
	}()
	defer func() {
		runCancel()
		<-done
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("direct attempt did not start")
	}

	if _, err := acceptStream.Write([]byte("blocked")); err != nil {
		t.Fatalf("accept write: %v", err)
	}
	_ = dialStream.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := dialStream.Read(make([]byte, 16)); err == nil {
		t.Fatalf("dial read %d bytes over relay under direct_only", n)
	}
}

func TestManagerDirectOnlyBlocksRelayBeforeDirectReady(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = ServeDevice(ctx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	var attempts atomic.Int32
	overrideConnectAttempt(t, func(attemptCtx context.Context, _ *tunnel.Session, _ bool, _ DirectConfig) error {
		attempts.Add(1)
		<-attemptCtx.Done()
		return attemptCtx.Err()
	})

	got := make(chan *tunnel.Session, 1)
	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{m.wsURL + "/api/salt/whip/ep1"},
		Dial: tunnel.DialConfig{
			Identity:         visitorID,
			PeerPublic:       hostID.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		},
		Direct:       DirectConfig{Policy: PolicyDirectOnly},
		ReconnectMin: 20 * time.Millisecond,
		ReconnectMax: 50 * time.Millisecond,
		OnSession: func(sess *tunnel.Session) {
			select {
			case got <- sess:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	go func() { _ = mgr.Run(ctx) }()

	var sess *tunnel.Session
	select {
	case sess = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("OnSession was not called")
	}

	stream, err := sess.OpenStream(context.Background())
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer stream.Close()
	if _, err := stream.Write([]byte("blocked-before-direct")); err != nil {
		t.Fatalf("stream write: %v", err)
	}
	_ = stream.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if n, err := stream.Read(make([]byte, 32)); err == nil {
		t.Fatalf("read %d bytes over relay before direct was ready", n)
	}
	if attempts.Load() == 0 {
		t.Fatal("direct attempt never started")
	}
}
