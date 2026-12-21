package relay

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/tunnel"
)

func echoDeviceHandler(hostID, visitorID tunnel.Identity) func(context.Context, carrier.Carrier) {
	return func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 3 * time.Second,
		})
		if err != nil {
			return
		}
		defer sess.Close()
		errs := make(chan error, 1)
		serveEcho(hctx, sess, errs)
	}
}

func echoOverSession(t *testing.T, sess *tunnel.Session, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := sess.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := stream.Write([]byte(payload)); err != nil {
		t.Fatalf("stream write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("stream read: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("stream read = %q, want %q", got, payload)
	}
}

func deviceTestIdentities(t *testing.T) (tunnel.Identity, tunnel.Identity) {
	t.Helper()
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	return hostID, visitorID
}

func TestServeDeviceMultipleLinkers(t *testing.T) {
	m1 := newMockLinker(t)
	m2 := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURLs: []string{
				m1.wsURL + "/api/salt/link/ep1/token-ep1",
				m2.wsURL + "/api/salt/link/ep1/token-ep1",
				m1.wsURL + "/api/salt/link/ep1/token-ep1",
			},
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m1.waitLink(t, "ep1", 2*time.Second)
	m2.waitLink(t, "ep1", 2*time.Second)

	dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
	defer dialCancel()
	sess, err := DialFailover(dialCtx, []string{m2.wsURL + "/api/salt/whip/ep1"}, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("DialFailover: %v", err)
	}
	defer sess.Close()
	echoOverSession(t, sess, "via-second-linker")

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop after cancel")
	}
}

func TestDialFailoverSkipsUnavailableLinkers(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

	paymentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "payment required", http.StatusPaymentRequired)
	}))
	defer paymentSrv.Close()
	paymentWS := "ws" + strings.TrimPrefix(paymentSrv.URL, "http")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	cfg := tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
	}
	urls := []string{
		paymentWS + "/api/salt/whip/ep1",
		m.wsURL + "/api/salt/whip/missing",
		m.wsURL + "/api/salt/whip/ep1",
	}
	sess, err := DialFailover(ctx, urls, cfg)
	if err != nil {
		t.Fatalf("DialFailover: %v", err)
	}
	defer sess.Close()
	echoOverSession(t, sess, "failover-ok")

	// All URLs failing still reports the linker status errors.
	_, err = DialFailover(ctx, urls[:2], cfg)
	if err == nil {
		t.Fatal("DialFailover succeeded with only failing URLs")
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("DialFailover err = %v, want StatusError in chain", err)
	}

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop after cancel")
	}
}

func TestDialFailoverSkipsHandshakeFailure(t *testing.T) {
	m1 := newMockLinker(t)
	m2 := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 2)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m1.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    func(_ context.Context, c carrier.Carrier) { _ = c.Close() },
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m2.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m1.waitLink(t, "ep1", 2*time.Second)
	m2.waitLink(t, "ep1", 2*time.Second)

	cfg := tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
	}
	urls := []string{
		m1.wsURL + "/api/salt/whip/ep1",
		m2.wsURL + "/api/salt/whip/ep1",
	}
	sess, err := DialFailover(ctx, urls, cfg)
	if err != nil {
		t.Fatalf("DialFailover: %v", err)
	}
	defer sess.Close()
	echoOverSession(t, sess, "handshake-failover")

	cancel()
	for i := 0; i < 2; i++ {
		select {
		case err := <-serveDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("ServeDevice did not stop after cancel")
		}
	}
}
