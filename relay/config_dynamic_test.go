package relay

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"remoon.net/well-f2f/carrier"
	"remoon.net/well-f2f/tunnel"
)

func TestServeDeviceWithConfigUsesNewLinkOnReconnect(t *testing.T) {
	m := newMockLinker(t)
	var mu sync.Mutex
	linkURL := m.wsURL + "/api/salt/link/ep1/token-ep1"
	cfg := func() (DeviceConfig, error) {
		mu.Lock()
		url := linkURL
		mu.Unlock()
		return DeviceConfig{
			LinkURLs:   []string{url},
			Handler:    func(context.Context, carrier.Carrier) {},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- ServeDeviceWithConfig(ctx, cfg) }()

	link1 := m.waitLink(t, "ep1", 2*time.Second)
	mu.Lock()
	linkURL = m.wsURL + "/api/salt/link/ep2/token-ep2"
	mu.Unlock()
	_ = link1.Close()

	m.waitLink(t, "ep2", 5*time.Second)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDeviceWithConfig err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeDeviceWithConfig did not stop")
	}
}

func TestManagerWithConfigReloadsOnReconnect(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)
	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	defer deviceCancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(deviceCtx, DeviceConfig{
			LinkURL: m.wsURL + "/api/salt/link/ep2/token-ep2",
			Handler: func(hctx context.Context, c carrier.Carrier) {
				sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
					Identity:         hostID,
					PeerPublic:       visitorID.Public,
					PairingCode:      "123456",
					TransportMode:    tunnel.TransportRelay,
					HandshakeTimeout: 3 * time.Second,
					Session:          tunnel.SessionConfig{IdleTimeout: -1},
				})
				if err != nil {
					return
				}
				defer sess.Close()
				select {
				case <-hctx.Done():
				case <-sess.Done():
				}
			},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep2", 2*time.Second)

	var mu sync.Mutex
	whipURL := m.wsURL + "/api/salt/whip/ep-missing"
	mgr, err := NewManagerWithConfig(func() (ManagerConfig, error) {
		mu.Lock()
		url := whipURL
		mu.Unlock()
		return ManagerConfig{
			WhipURLs: []string{url},
			Dial: tunnel.DialConfig{
				Identity:         visitorID,
				PeerPublic:       hostID.Public,
				PairingCode:      "123456",
				HandshakeTimeout: 3 * time.Second,
				Session:          tunnel.SessionConfig{IdleTimeout: -1},
			},
			Direct:       DirectConfig{Policy: PolicyRelayOnly},
			Offerer:      true,
			ReconnectMin: 20 * time.Millisecond,
			ReconnectMax: 50 * time.Millisecond,
		}, nil
	})
	if err != nil {
		t.Fatalf("NewManagerWithConfig: %v", err)
	}
	managerCtx, managerCancel := context.WithCancel(context.Background())
	defer managerCancel()
	runDone := make(chan error, 1)
	go func() { runDone <- mgr.Run(managerCtx) }()
	defer func() {
		_ = mgr.Close()
		<-runDone
	}()

	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	whipURL = m.wsURL + "/api/salt/whip/ep2"
	mu.Unlock()

	sessCtx, sessCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sess, err := mgr.Session(sessCtx)
	sessCancel()
	if err != nil {
		t.Fatalf("manager.Session after config change: %v", err)
	}
	if sess == nil {
		t.Fatal("manager returned nil session")
	}

	deviceCancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}
