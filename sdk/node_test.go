package sdk

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
)

type testConfig struct {
	mu     sync.Mutex
	domain string
	direct relay.DirectConfig
	peers  []PeerConfig
	device *DeviceConfig
}

func (c *testConfig) Domain() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.domain
}

func (c *testConfig) Direct() relay.DirectConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.direct
}

func (c *testConfig) Peers() []PeerConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]PeerConfig(nil), c.peers...)
}

func (c *testConfig) Device() (*DeviceConfig, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.device == nil {
		return nil, false
	}
	dev := *c.device
	return &dev, true
}

func (c *testConfig) setPeers(peers []PeerConfig) {
	c.mu.Lock()
	c.peers = peers
	c.mu.Unlock()
}

func (c *testConfig) setDevice(device *DeviceConfig) {
	c.mu.Lock()
	c.device = device
	c.mu.Unlock()
}

func TestNewNodeFromConfig(t *testing.T) {
	cfg := &testConfig{}
	cfg.setDevice(&DeviceConfig{
		DeviceConfig: relay.DeviceConfig{
			LinkURLs:   []string{"ws://127.0.0.1:1/api/salt/link/ep/token"},
			BackoffMin: 10 * time.Millisecond,
			BackoffMax: 20 * time.Millisecond,
		},
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "ok")
			}),
		},
	})
	node, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	empty, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode empty config: %v", err)
	}
	if err := empty.Close(); err != nil {
		t.Fatalf("Close empty node: %v", err)
	}
}

func TestNodeImperativePeerOperations(t *testing.T) {
	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	do := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://echo.alice.well.localhost/", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		_, err = node.Do(req)
		return err
	}
	if err := do(time.Second); !errors.Is(err, gateway.ErrUnknownFriend) {
		t.Fatalf("Do before add err = %v, want ErrUnknownFriend", err)
	}

	peer := PeerConfig{
		Name: "alice",
		ManagerConfig: relay.ManagerConfig{
			WhipURLs: []string{"ws://127.0.0.1:1/api/salt/whip/ep"},
		},
	}
	if err := node.AddPeer(peer); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	if stored, ok := node.peerConfig("alice"); !ok || stored.IP != DefaultPeerIP {
		t.Fatalf("peer IP = %q (ok=%v), want %q", stored.IP, ok, DefaultPeerIP)
	}
	if err := node.AddPeer(peer); err == nil {
		t.Fatal("duplicate AddPeer succeeded")
	}
	if err := node.AddPeer(PeerConfig{Name: "bad", IP: "not-an-ip"}); err == nil {
		t.Fatal("AddPeer accepted invalid IP")
	}
	if err := do(100 * time.Millisecond); errors.Is(err, gateway.ErrUnknownFriend) || err == nil {
		t.Fatalf("Do after add err = %v, want session/dial error", err)
	}

	peer.WhipURLs = nil
	peer.IP = "127.0.0.9"
	if err := node.UpdatePeer(peer); err != nil {
		t.Fatalf("UpdatePeer: %v", err)
	}
	if stored, _ := node.peerConfig("alice"); stored.IP != "127.0.0.9" {
		t.Fatalf("peer IP after update = %q, want 127.0.0.9", stored.IP)
	}
	peer.IP = ""
	if err := node.UpdatePeer(peer); err != nil {
		t.Fatalf("UpdatePeer reset IP: %v", err)
	}
	if stored, _ := node.peerConfig("alice"); stored.IP != DefaultPeerIP {
		t.Fatalf("peer IP after empty update = %q, want %q", stored.IP, DefaultPeerIP)
	}
	node.mu.Lock()
	_, hasManager := node.managers["alice"]
	node.mu.Unlock()
	if hasManager {
		t.Fatal("UpdatePeer removing whipURLs did not close the manager")
	}

	if err := node.UpdatePeer(PeerConfig{Name: "missing"}); err == nil {
		t.Fatal("UpdatePeer on missing peer succeeded")
	}
	if err := node.RemovePeer("alice"); err != nil {
		t.Fatalf("RemovePeer: %v", err)
	}
	if err := do(time.Second); !errors.Is(err, gateway.ErrUnknownFriend) {
		t.Fatalf("Do after remove err = %v, want ErrUnknownFriend", err)
	}
}

func TestNodeImperativeDeviceOperations(t *testing.T) {
	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	opts := DeviceOptions{
		TransportMode:    3,
		HandshakeTimeout: 2 * time.Second,
		BackoffMin:       10 * time.Millisecond,
		BackoffMax:       20 * time.Millisecond,
	}
	if err := node.SetDeviceOptions(opts); err != nil {
		t.Fatalf("SetDeviceOptions: %v", err)
	}
	if err := node.AddLinkURL("ws://127.0.0.1:1/api/salt/link/ep1/token"); err != nil {
		t.Fatalf("AddLinkURL: %v", err)
	}
	if err := node.AddLinkURL("ws://127.0.0.1:1/api/salt/link/ep1/token"); err == nil {
		t.Fatal("duplicate AddLinkURL succeeded")
	}
	if err := node.SetLinkURLs([]string{"ws://127.0.0.1:1/api/salt/link/ep2/token"}); err != nil {
		t.Fatalf("SetLinkURLs: %v", err)
	}
	node.mu.Lock()
	links := len(node.links)
	gotOpts := node.device
	node.mu.Unlock()
	if links != 1 {
		t.Fatalf("links = %d, want 1", links)
	}
	if gotOpts.TransportMode != opts.TransportMode || gotOpts.HandshakeTimeout != opts.HandshakeTimeout {
		t.Fatalf("device options = %+v, want %+v", gotOpts, opts)
	}
	if err := node.RemoveLinkURL("ws://127.0.0.1:1/api/salt/link/ep2/token"); err != nil {
		t.Fatalf("RemoveLinkURL: %v", err)
	}
	node.mu.Lock()
	links = len(node.links)
	node.mu.Unlock()
	if links != 0 {
		t.Fatalf("links after remove = %d, want 0", links)
	}

	echo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})
	if err := node.AddService("Echo", echo); err != nil {
		t.Fatalf("AddService: %v", err)
	}
	if err := node.AddService("echo", echo); err == nil {
		t.Fatal("duplicate AddService succeeded")
	}
	if _, ok := node.serviceHandlers()["echo"]; !ok {
		t.Fatal("service echo not found after AddService")
	}
	if err := node.RemoveService("echo"); err != nil {
		t.Fatalf("RemoveService: %v", err)
	}
	if _, ok := node.serviceHandlers()["echo"]; ok {
		t.Fatal("service echo still present after RemoveService")
	}
	if err := node.SetServices(map[string]http.Handler{"api": echo}); err != nil {
		t.Fatalf("SetServices: %v", err)
	}
	if _, ok := node.serviceHandlers()["api"]; !ok {
		t.Fatal("service api not found after SetServices")
	}
}
