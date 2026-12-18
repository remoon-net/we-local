package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/shynome/websocket"

	"remoon.net/well-f2f/carrier"
	"remoon.net/well-f2f/tunnel"
)

// mockLinker mirrors the parts of salt-linker this package relies on: the
// device link is a WebSocket carrying a yamux.Client session, and whip
// requests are reverse-proxied to the device as yamux streams.
type mockLinker struct {
	mu    sync.Mutex
	links map[string]*yamux.Session
	srv   *httptest.Server
	wsURL string
}

func newMockLinker(t *testing.T) *mockLinker {
	t.Helper()
	m := &mockLinker{links: make(map[string]*yamux.Session)}
	mux := http.NewServeMux()

	mux.HandleFunc("/api/salt/link/{ep}/{token}", func(w http.ResponseWriter, r *http.Request) {
		ep := r.PathValue("ep")
		if r.PathValue("token") != "token-"+ep {
			http.Error(w, "token is incorrect", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: []string{"*"},
			Subprotocols:   []string{"wshttp", "link"},
		})
		if err != nil {
			return
		}
		netConn := websocket.NetConn(r.Context(), conn, websocket.MessageBinary)
		sess, err := yamux.Client(netConn, yamuxConfig())
		if err != nil {
			_ = conn.CloseNow()
			return
		}
		m.mu.Lock()
		if old, ok := m.links[ep]; ok {
			_ = old.Close()
		}
		m.links[ep] = sess
		m.mu.Unlock()

		<-sess.CloseChan()
		m.mu.Lock()
		if m.links[ep] == sess {
			delete(m.links, ep)
		}
		m.mu.Unlock()
		_ = conn.CloseNow()
	})

	mux.HandleFunc("/api/salt/whip/{ep}", func(w http.ResponseWriter, r *http.Request) {
		ep := r.PathValue("ep")
		m.mu.Lock()
		sess := m.links[ep]
		m.mu.Unlock()
		if sess == nil {
			http.Error(w, "device is offline", http.StatusServiceUnavailable)
			return
		}
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "device is online (only allow websocket connection)", http.StatusUpgradeRequired)
			return
		}
		target, _ := url.Parse("http://yamux.proxy/")
		proxy := httputil.NewSingleHostReverseProxy(target)
		proxy.Transport = &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return sess.Open()
			},
		}
		proxy.ServeHTTP(w, r)
	})

	m.srv = httptest.NewServer(mux)
	m.wsURL = "ws" + strings.TrimPrefix(m.srv.URL, "http")
	t.Cleanup(func() {
		m.closeAll()
		m.srv.Close()
	})
	return m
}

func (m *mockLinker) link(ep string) *yamux.Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.links[ep]
}

func (m *mockLinker) waitLink(t *testing.T, ep string, timeout time.Duration) *yamux.Session {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if sess := m.link(ep); sess != nil {
			return sess
		}
		if time.Now().After(deadline) {
			t.Fatalf("device link %q did not appear", ep)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (m *mockLinker) closeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sess := range m.links {
		_ = sess.Close()
	}
	m.links = make(map[string]*yamux.Session)
}

func TestDeviceAndDialOverMockLinker(t *testing.T) {
	m := newMockLinker(t)
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deviceErrs := make(chan error, 4)
	handler := func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 3 * time.Second,
		})
		if err != nil {
			deviceErrs <- err
			return
		}
		defer sess.Close()
		stream, err := sess.AcceptStream(hctx)
		if err != nil {
			deviceErrs <- err
			return
		}
		defer stream.Close()
		buf := make([]byte, 5)
		if _, err := io.ReadFull(stream, buf); err != nil {
			deviceErrs <- err
			return
		}
		if _, err := stream.Write(append([]byte("echo:"), buf...)); err != nil {
			deviceErrs <- err
			return
		}
		<-hctx.Done()
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    handler,
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	dialCtx, dialCancel := context.WithTimeout(ctx, 3*time.Second)
	defer dialCancel()
	c, err := DialWhip(dialCtx, m.wsURL+"/api/salt/whip/ep1")
	if err != nil {
		t.Fatalf("DialWhip: %v", err)
	}
	sess, err := tunnel.Dial(dialCtx, c, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("tunnel.Dial: %v", err)
	}
	defer sess.Close()

	stream, err := sess.OpenStream(dialCtx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := stream.Write([]byte("hello")); err != nil {
		t.Fatalf("stream write: %v", err)
	}
	want := []byte("echo:hello")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("stream read: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("stream read = %q, want %q", got, want)
	}

	select {
	case err := <-deviceErrs:
		t.Fatalf("device handler error: %v", err)
	default:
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

func TestDialWhipOffline(t *testing.T) {
	m := newMockLinker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := DialWhip(ctx, m.wsURL+"/api/salt/whip/missing")
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("DialWhip err = %v, want StatusError", err)
	}
	if statusErr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", statusErr.Code, http.StatusServiceUnavailable)
	}
}

func TestServeDeviceReconnectsAfterLinkDrop(t *testing.T) {
	m := newMockLinker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    func(context.Context, carrier.Carrier) {},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()

	first := m.waitLink(t, "ep1", 2*time.Second)
	_ = first.Close()

	deadline := time.Now().Add(2 * time.Second)
	var second *yamux.Session
	for {
		m.mu.Lock()
		sess := m.links["ep1"]
		m.mu.Unlock()
		if sess != nil && sess != first {
			second = sess
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("device did not reconnect link")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if second == nil {
		t.Fatal("reconnected session is nil")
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
