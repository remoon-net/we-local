package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/gateway"
	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

type testConfig struct {
	mu             sync.Mutex
	domain         string
	profiles       map[string]Profile
	defaultProfile string
	peers          []PeerConfig
	device         *DeviceConfig
}

func (c *testConfig) Domain() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.domain
}

func (c *testConfig) Profiles() map[string]Profile {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.profiles == nil {
		return map[string]Profile{
			"default": {Direct: relay.DirectConfig{Policy: relay.PolicyAuto}},
		}
	}
	out := make(map[string]Profile, len(c.profiles))
	for name, profile := range c.profiles {
		out[name] = profile
	}
	return out
}

func (c *testConfig) DefaultProfile() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.defaultProfile != "" {
		return c.defaultProfile
	}
	return "default"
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

func TestNewNodeCustomDomain(t *testing.T) {
	node, err := NewNode(&testConfig{domain: "custom.localhost"})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	req, err := http.NewRequest(http.MethodGet, "http://echo.alice.custom.localhost/", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if _, err := node.Do(req); !errors.Is(err, gateway.ErrUnknownFriend) {
		t.Fatalf("custom domain err = %v, want ErrUnknownFriend", err)
	}

	legacyReq, err := http.NewRequest(http.MethodGet, "http://echo.alice.we.localhost/", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if _, err := node.Do(legacyReq); !errors.Is(err, gateway.ErrInvalidHost) {
		t.Fatalf("legacy domain err = %v, want ErrInvalidHost", err)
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
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://echo.alice.we.localhost/", nil)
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
	if err := do(100 * time.Millisecond); !errors.Is(err, ErrPeerNotConnected) {
		t.Fatalf("Do without manager or inbound session err = %v, want ErrPeerNotConnected", err)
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

func TestNodePeerStatuses(t *testing.T) {
	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	if _, ok := node.PeerStatus("alice"); ok {
		t.Fatal("unknown peer reported a status")
	}
	if len(node.PeerStatuses()) != 0 {
		t.Fatalf("empty node statuses = %v, want empty", node.PeerStatuses())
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
	status, ok := node.PeerStatus("alice")
	if !ok || status.Name != "alice" || status.Connected || status.Transport != "" || status.Outbound || status.Inbound {
		t.Fatalf("disconnected peer status = %+v (ok=%v)", status, ok)
	}
	if statuses := node.PeerStatuses(); len(statuses) != 1 || statuses["alice"].Connected {
		t.Fatalf("node statuses = %+v, want alice disconnected", statuses)
	}

	if err := node.RemovePeer("alice"); err != nil {
		t.Fatalf("RemovePeer: %v", err)
	}
	if _, ok := node.PeerStatus("alice"); ok {
		t.Fatal("removed peer still reported a status")
	}
}

func TestNodeImperativeDeviceOperations(t *testing.T) {
	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer func() { _ = node.Close() }()

	opts := DeviceOptions{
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
	if _, ok := node.LinkStatuses()["ws://127.0.0.1:1/api/salt/link/ep1/token"]; !ok {
		t.Fatal("LinkStatuses missing added link")
	}
	if err := node.AddLinkURL("ws://127.0.0.1:1/api/salt/link/ep1/token"); err == nil {
		t.Fatal("duplicate AddLinkURL succeeded")
	}
	if err := node.SetLinkURLs([]string{"ws://127.0.0.1:1/api/salt/link/ep2/token"}); err != nil {
		t.Fatalf("SetLinkURLs: %v", err)
	}
	if statuses := node.LinkStatuses(); len(statuses) != 1 {
		t.Fatalf("LinkStatuses = %v, want only ep2", statuses)
	}
	node.mu.Lock()
	links := len(node.links)
	gotOpts := node.device
	node.mu.Unlock()
	if links != 1 {
		t.Fatalf("links = %d, want 1", links)
	}
	if gotOpts.HandshakeTimeout != opts.HandshakeTimeout {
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

func TestAcceptConfigPairingMode(t *testing.T) {
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	otherID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate other identity: %v", err)
	}

	accept, matched, err := acceptConfigFor(DeviceConfig{}, []PeerConfig{
		{
			Name:    "pairing",
			Pairing: true,
			ManagerConfig: relay.ManagerConfig{
				Dial: tunnel.DialConfig{Identity: hostID, PairingCode: "secret"},
			},
		},
	})
	if err != nil {
		t.Fatalf("acceptConfigFor pairing: %v", err)
	}
	target, ok := accept.Resolve(tunnel.KeyTag(hostID.Public))
	if !ok {
		t.Fatal("pairing target not resolved")
	}
	if _, err := target.Verify(visitorID.Public, "wrong"); !errors.Is(err, tunnel.ErrPairing) {
		t.Fatalf("wrong pairing code err = %v, want ErrPairing", err)
	}
	if name, _ := matched.get(); name != "" {
		t.Fatalf("matched set after wrong code: %q", name)
	}
	psk, err := target.Verify(visitorID.Public, "secret")
	if err != nil {
		t.Fatalf("verify pairing: %v", err)
	}
	if len(psk) != 0 {
		t.Fatalf("pairing verify returned psk %x, want nil", psk)
	}
	if name, static := matched.get(); name != "pairing" || !bytes.Equal(static, visitorID.Public) {
		t.Fatalf("matched = %q/%x, want pairing/%x", name, static, visitorID.Public)
	}

	accept, matched, err = acceptConfigFor(DeviceConfig{}, []PeerConfig{
		{
			Name: "regular",
			ManagerConfig: relay.ManagerConfig{
				Dial: tunnel.DialConfig{Identity: hostID, PeerPublic: otherID.Public, PairingCode: "secret"},
			},
		},
	})
	if err != nil {
		t.Fatalf("acceptConfigFor regular: %v", err)
	}
	target, ok = accept.Resolve(tunnel.KeyTag(hostID.Public))
	if !ok {
		t.Fatal("regular target not resolved")
	}
	if _, err := target.Verify(visitorID.Public, "secret"); !errors.Is(err, tunnel.ErrPairing) {
		t.Fatalf("regular pubkey mismatch err = %v, want ErrPairing", err)
	}
	if name, _ := matched.get(); name != "" {
		t.Fatalf("regular matched after pubkey mismatch: %q", name)
	}
}

func TestNodePairingModeInboundHandshake(t *testing.T) {
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.SetDeviceOptions(DeviceOptions{}); err != nil {
		t.Fatalf("SetDeviceOptions: %v", err)
	}

	type paired struct {
		name string
		pub  []byte
	}
	pairedCh := make(chan paired, 1)
	node.SetOnPaired(func(name string, peerPublic []byte) {
		pairedCh <- paired{name: name, pub: append([]byte(nil), peerPublic...)}
	})

	if err := node.AddPeer(PeerConfig{Name: "bad", Pairing: true}); err == nil {
		t.Fatal("AddPeer accepted pairing peer without pairing code")
	}
	if err := node.AddPeer(PeerConfig{
		Name:    "alice",
		Pairing: true,
		ManagerConfig: relay.ManagerConfig{
			Dial: tunnel.DialConfig{Identity: hostID, PairingCode: "secret"},
		},
	}); err != nil {
		t.Fatalf("AddPeer pairing: %v", err)
	}

	p := carrier.NewMemoryPair(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		node.HandleCarrier(ctx, p.B)
		close(done)
	}()

	dialCtx, dialCancel := context.WithTimeout(ctx, 3*time.Second)
	defer dialCancel()
	sess, err := tunnel.Dial(dialCtx, p.A, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "secret",
		HandshakeTimeout: 2 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	})
	if err != nil {
		t.Fatalf("tunnel.Dial: %v", err)
	}

	select {
	case got := <-pairedCh:
		if got.name != "alice" {
			t.Fatalf("OnPaired name = %q, want alice", got.name)
		}
		if !bytes.Equal(got.pub, visitorID.Public) {
			t.Fatalf("OnPaired pub = %x, want %x", got.pub, visitorID.Public)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnPaired was not called")
	}
	stored, ok := node.peerConfig("alice")
	if !ok {
		t.Fatal("pairing peer disappeared after handshake")
	}
	if !bytes.Equal(stored.Dial.PeerPublic, visitorID.Public) {
		t.Fatalf("stored PeerPublic = %x, want %x", stored.Dial.PeerPublic, visitorID.Public)
	}

	_ = sess.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleCarrier did not exit after session close")
	}
}

func TestNodeReusesInboundSessionForOutboundRequests(t *testing.T) {
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.SetDeviceOptions(DeviceOptions{}); err != nil {
		t.Fatalf("SetDeviceOptions: %v", err)
	}
	if err := node.AddPeer(PeerConfig{
		Name: "alice",
		ManagerConfig: relay.ManagerConfig{
			Dial: tunnel.DialConfig{
				Identity:    hostID,
				PeerPublic:  visitorID.Public,
				PairingCode: "123456",
			},
		},
	}); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}

	p := carrier.NewMemoryPair(64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		node.HandleCarrier(ctx, p.B)
		close(done)
	}()

	sess, err := tunnel.Dial(ctx, p.A, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	})
	if err != nil {
		t.Fatalf("tunnel.Dial: %v", err)
	}
	defer sess.Close()

	gw, err := gateway.NewNode(gateway.NodeConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "ok")
			}),
		},
	})
	if err != nil {
		t.Fatalf("gateway.NewNode: %v", err)
	}
	defer func() { _ = gw.Close() }()
	gwDone := make(chan struct{})
	go func() {
		_ = gw.ServeSession(ctx, sess)
		close(gwDone)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://echo.alice.we.localhost/", nil)
		if err != nil {
			reqCancel()
			t.Fatalf("new request: %v", err)
		}
		resp, err := node.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			reqCancel()
			if readErr == nil && resp.StatusCode == http.StatusOK && string(body) == "ok" {
				break
			}
		} else {
			reqCancel()
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbound-only peer request failed: err=%v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	_ = sess.Close()
	select {
	case <-gwDone:
	case <-time.After(2 * time.Second):
		t.Fatal("gateway ServeSession did not exit after session close")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleCarrier did not exit after session close")
	}
}

func TestNodeInboundSessionHonorsPeerDirectPolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     relay.Policy
		wantDirect bool
	}{
		{name: "relay_only", policy: relay.PolicyRelayOnly, wantDirect: false},
		{name: "auto", policy: relay.PolicyAuto, wantDirect: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hostID, err := tunnel.GenerateIdentity()
			if err != nil {
				t.Fatalf("generate host identity: %v", err)
			}
			visitorID, err := tunnel.GenerateIdentity()
			if err != nil {
				t.Fatalf("generate visitor identity: %v", err)
			}

			cfg := &testConfig{
				profiles: map[string]Profile{
					"default": {
						Direct: relay.DirectConfig{
							Policy:          tc.policy,
							IncludeLoopback: true,
							Timeout:         3 * time.Second,
							RetryMin:        20 * time.Millisecond,
							RetryMax:        100 * time.Millisecond,
						},
					},
				},
			}
			node, err := NewNode(cfg)
			if err != nil {
				t.Fatalf("NewNode: %v", err)
			}
			t.Cleanup(func() { _ = node.Close() })
			if err := node.AddPeer(PeerConfig{
				Name: "alice",
				ManagerConfig: relay.ManagerConfig{
					Dial: tunnel.DialConfig{
						Identity:    hostID,
						PeerPublic:  visitorID.Public,
						PairingCode: "123456",
					},
				},
			}); err != nil {
				t.Fatalf("AddPeer: %v", err)
			}

			p := carrier.NewMemoryPair(64)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				node.HandleCarrier(ctx, p.B)
				close(done)
			}()

			sess, err := tunnel.Dial(ctx, p.A, tunnel.DialConfig{
				Identity:         visitorID,
				PeerPublic:       hostID.Public,
				PairingCode:      "123456",
				HandshakeTimeout: 2 * time.Second,
				Session:          tunnel.SessionConfig{IdleTimeout: -1},
			})
			if err != nil {
				t.Fatalf("tunnel.Dial: %v", err)
			}
			defer sess.Close()

			go func() {
				_ = relay.RunDirect(ctx, sess, true, relay.DirectConfig{
					Policy:          relay.PolicyAuto,
					IncludeLoopback: true,
					Timeout:         3 * time.Second,
					RetryMin:        20 * time.Millisecond,
					RetryMax:        100 * time.Millisecond,
				})
			}()

			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if sess.DirectActive() == tc.wantDirect {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if sess.DirectActive() != tc.wantDirect {
				t.Fatalf("direct active = %v, want %v", sess.DirectActive(), tc.wantDirect)
			}

			_ = sess.Close()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("handleCarrier did not exit after session close")
			}
		})
	}
}

func TestProfileTransportMode(t *testing.T) {
	for _, tc := range []struct {
		policy relay.Policy
		want   uint8
	}{
		{policy: relay.PolicyRelayOnly, want: tunnel.TransportRelay},
		{policy: relay.PolicyDirectOnly, want: tunnel.TransportDirect},
		{policy: relay.PolicyAuto, want: tunnel.TransportRelay | tunnel.TransportDirect},
		{policy: "", want: tunnel.TransportRelay | tunnel.TransportDirect},
	} {
		profile := Profile{Direct: relay.DirectConfig{Policy: tc.policy}}
		if got := profile.transportMode(); got != tc.want {
			t.Errorf("policy %q transportMode = %d, want %d", tc.policy, got, tc.want)
		}
	}
}

func TestNodeSetProfilesUpdatesPeer(t *testing.T) {
	relayProfile := Profile{
		Direct: relay.DirectConfig{Policy: relay.PolicyRelayOnly},
	}
	cfg := &testConfig{
		profiles: map[string]Profile{
			"default": {Direct: relay.DirectConfig{Policy: relay.PolicyAuto}},
			"relay":   relayProfile,
		},
		defaultProfile: "default",
	}
	node, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.AddPeer(PeerConfig{Name: "alice", Profile: "relay"}); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}
	stored, ok := node.peerConfig("alice")
	if !ok {
		t.Fatal("peer not stored")
	}
	if stored.Direct.Policy != relay.PolicyRelayOnly || stored.transportMode != tunnel.TransportRelay {
		t.Fatalf("peer resolved profile = policy %q mode %d", stored.Direct.Policy, stored.transportMode)
	}

	updated := map[string]Profile{
		"default": {Direct: relay.DirectConfig{Policy: relay.PolicyAuto}},
		"relay":   {Direct: relay.DirectConfig{Policy: relay.PolicyDirectOnly}},
	}
	if err := node.SetProfiles(updated, "default"); err != nil {
		t.Fatalf("SetProfiles: %v", err)
	}
	stored, ok = node.peerConfig("alice")
	if !ok {
		t.Fatal("peer disappeared after SetProfiles")
	}
	if stored.Direct.Policy != relay.PolicyDirectOnly || stored.transportMode != tunnel.TransportDirect {
		t.Fatalf("peer after SetProfiles = policy %q mode %d", stored.Direct.Policy, stored.transportMode)
	}
}
