package relay

import (
	"context"
	"errors"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/tunnel"
)

func TestManagerReconnectsAfterDirectDrop(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	defer deviceCancel()
	deviceHandler := func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		})
		if err != nil {
			return
		}
		defer sess.Close()
		errs := make(chan error, 1)
		go serveEcho(hctx, sess, errs)
		_ = RunDirect(hctx, sess, false, DirectConfig{
			Policy:          PolicyAuto,
			IncludeLoopback: true,
			Timeout:         10 * time.Second,
			RetryMin:        20 * time.Millisecond,
			RetryMax:        50 * time.Millisecond,
		})
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(deviceCtx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    deviceHandler,
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{m.wsURL + "/api/salt/whip/ep1"},
		Dial: tunnel.DialConfig{
			Identity:         visitorID,
			PeerPublic:       hostID.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		},
		Direct: DirectConfig{
			Policy:          PolicyAuto,
			IncludeLoopback: true,
			Timeout:         10 * time.Second,
			RetryMin:        20 * time.Millisecond,
			RetryMax:        50 * time.Millisecond,
		},
		Offerer:      true,
		ReconnectMin: 20 * time.Millisecond,
		ReconnectMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	managerCtx, managerCancel := context.WithCancel(context.Background())
	defer managerCancel()
	runDone := make(chan error, 1)
	go func() { runDone <- mgr.Run(managerCtx) }()

	sessCtx, sessCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sess1, err := mgr.Session(sessCtx)
	sessCancel()
	if err != nil {
		t.Fatalf("manager.Session (first): %v", err)
	}
	waitForCondition(t, 10*time.Second, func() bool {
		return sess1.DirectActive()
	}, "first session did not upgrade to direct")
	if status := mgr.Status(); !status.Connected || !status.Direct || status.SessionID != sess1.ID() {
		t.Fatalf("manager status = %+v, want connected direct session %s", status, sess1.ID())
	}
	echoOverSession(t, sess1, "before-drop")
	waitForCondition(t, 5*time.Second, func() bool {
		return sess1.RelayClosed()
	}, "first session did not close relay after direct traffic")

	direct := sess1.DirectCarrier()
	if direct == nil {
		t.Fatal("first session has no direct carrier")
	}
	_ = direct.Close()
	select {
	case <-sess1.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("first session did not close after direct drop with relay closed")
	}

	sessCtx, sessCancel = context.WithTimeout(context.Background(), 10*time.Second)
	sess2, err := mgr.Session(sessCtx)
	sessCancel()
	if err != nil {
		t.Fatalf("manager.Session (second): %v", err)
	}
	if sess2 == sess1 {
		t.Fatal("manager returned the dead session after reconnect")
	}
	waitForCondition(t, 10*time.Second, func() bool {
		return sess2.DirectActive()
	}, "recovered session did not upgrade to direct")
	echoOverSession(t, sess2, "after-recovery")
	waitForCondition(t, 5*time.Second, func() bool {
		return sess2.RelayClosed()
	}, "recovered session did not close relay after direct traffic")

	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Manager.Run err = %v, want nil after Close", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Manager.Run did not stop after Close")
	}
	closedCtx, closedCancel := context.WithTimeout(context.Background(), time.Second)
	defer closedCancel()
	if _, err := mgr.Session(closedCtx); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("Session after Close err = %v, want ErrManagerClosed", err)
	}
	if status := mgr.Status(); status.Connected {
		t.Fatalf("manager status after Close = %+v, want disconnected", status)
	}

	deviceCancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop after cancel")
	}
}

func TestManagerOnDemandConnectsOnSession(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)
	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	defer deviceCancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(deviceCtx, DeviceConfig{
			LinkURL: m.wsURL + "/api/salt/link/ep1/token-ep1",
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
				<-sess.Done()
			},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{m.wsURL + "/api/salt/whip/ep1"},
		Dial: tunnel.DialConfig{
			Identity:         visitorID,
			PeerPublic:       hostID.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 3 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		},
		Direct:       DirectConfig{Policy: PolicyRelayOnly},
		Offerer:      true,
		OnDemand:     true,
		ReconnectMin: 20 * time.Millisecond,
		ReconnectMax: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	managerCtx, managerCancel := context.WithCancel(context.Background())
	defer managerCancel()
	runDone := make(chan error, 1)
	go func() { runDone <- mgr.Run(managerCtx) }()

	time.Sleep(150 * time.Millisecond)
	if status := mgr.Status(); status.Connected || status.Connecting {
		t.Fatalf("idle manager status = %+v, want disconnected", status)
	}

	sessCtx, sessCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sess, err := mgr.Session(sessCtx)
	sessCancel()
	if err != nil {
		t.Fatalf("manager.Session: %v", err)
	}
	if status := mgr.Status(); !status.Connected || status.Direct || status.SessionID != sess.ID() {
		t.Fatalf("connected manager status = %+v, want relay session %s", status, sess.ID())
	}

	_ = sess.Close()
	waitForCondition(t, 3*time.Second, func() bool {
		status := mgr.Status()
		return !status.Connected && !status.Connecting
	}, "manager did not return to idle after session close")
	time.Sleep(150 * time.Millisecond)
	if status := mgr.Status(); status.Connected || status.Connecting {
		t.Fatalf("manager reconnected without demand: %+v", status)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Manager.Run err = %v, want nil after Close", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Manager.Run did not stop after Close")
	}
	deviceCancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop after cancel")
	}
}

func TestManagerOnDemandStatusConnecting(t *testing.T) {
	host, visitor := deviceTestIdentities(t)
	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{"ws://127.0.0.1:1/api/salt/whip/ep1"},
		Dial: tunnel.DialConfig{
			Identity:         visitor,
			PeerPublic:       host.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 100 * time.Millisecond,
		},
		Direct:       DirectConfig{Policy: PolicyRelayOnly},
		OnDemand:     true,
		ReconnectMin: 20 * time.Millisecond,
		ReconnectMax: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- mgr.Run(ctx) }()
	defer func() {
		_ = mgr.Close()
		<-runDone
	}()

	if status := mgr.Status(); status.Connected || status.Connecting {
		t.Fatalf("idle manager status = %+v, want disconnected", status)
	}
	sessCtx, sessCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer sessCancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := mgr.Session(sessCtx)
		errCh <- err
	}()
	waitForCondition(t, 2*time.Second, func() bool {
		return mgr.Status().Connecting
	}, "manager did not report connecting")
	if err := <-errCh; err == nil {
		t.Fatal("Session succeeded for unreachable linker")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		status := mgr.Status()
		return !status.Connected && !status.Connecting
	}, "manager did not stop connecting after waiter timed out")
}

func TestManagerRunReturnsOnContextCancel(t *testing.T) {
	host, visitor := deviceTestIdentities(t)
	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{"ws://127.0.0.1:1/api/salt/whip/ep1"},
		Dial: tunnel.DialConfig{
			Identity:         visitor,
			PeerPublic:       host.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 200 * time.Millisecond,
		},
		ReconnectMin: 10 * time.Millisecond,
		ReconnectMax: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := mgr.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run err = %v, want context.DeadlineExceeded", err)
	}
}

func TestManagerInvokesOnSession(t *testing.T) {
	m := newMockLinker(t)
	hostID, visitorID := deviceTestIdentities(t)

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

	select {
	case sess := <-got:
		if sess == nil {
			t.Fatal("OnSession received nil session")
		}
		echoOverSession(t, sess, "on-session")
	case <-time.After(5 * time.Second):
		t.Fatal("OnSession was not called")
	}
}
