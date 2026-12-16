package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/tunnel"
)

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type saltLinker struct {
	baseURL    string
	wsURL      string
	adminToken string
	userID     string
	cmd        *exec.Cmd
	logs       *safeBuffer
}

type linkerEndpoint struct {
	id      string
	linkURL string
	whipURL string
}

func saltLinkerBinary(t *testing.T) string {
	t.Helper()
	path := os.Getenv("SALT_LINKER_BIN")
	if path == "" {
		path = filepath.Clean(filepath.Join("..", "..", "salt-linker", "salt-linker"))
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("salt-linker binary not found at %s (set SALT_LINKER_BIN or build ../salt-linker/salt-linker): %v", path, err)
	}
	return path
}

func startSaltLinker(t *testing.T) *saltLinker {
	t.Helper()
	bin := saltLinkerBinary(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	dir := t.TempDir()

	email := "admin@example.com"
	password := "supersecret123"
	create := exec.Command(bin, "superuser", "create", email, password, "--dir", dir)
	if out, err := create.CombinedOutput(); err != nil {
		t.Fatalf("salt-linker superuser create: %v: %s", err, out)
	}

	logs := &safeBuffer{}
	cmd := exec.Command(bin, "serve", "--http="+addr, "--dir", dir)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start salt-linker: %v", err)
	}
	l := &saltLinker{
		baseURL: "http://" + addr,
		wsURL:   "ws://" + addr,
		cmd:     cmd,
		logs:    logs,
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	client := &http.Client{Timeout: 300 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(l.baseURL + "/api/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("salt-linker did not become healthy: %v\nlogs:\n%s", err, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	var auth struct {
		Token string `json:"token"`
	}
	l.postJSON(t, "/api/collections/_superusers/auth-with-password", "", map[string]any{
		"identity": email,
		"password": password,
	}, &auth)
	l.adminToken = auth.Token

	var user struct {
		ID string `json:"id"`
	}
	l.postJSON(t, "/api/collections/users/records", l.adminToken, map[string]any{
		"email":           "friend@example.com",
		"password":        "password123",
		"passwordConfirm": "password123",
	}, &user)
	l.userID = user.ID
	return l
}

func (l *saltLinker) request(t *testing.T, method, path, token string, body any, out any) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s: %v", path, err)
		}
		rdr = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, l.baseURL+path, rdr)
	if err != nil {
		t.Fatalf("new request %s: %v", path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("%s %s: status %d: %s", method, path, resp.StatusCode, data)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatalf("decode %s: %v: %s", path, err, data)
		}
	}
}

func (l *saltLinker) postJSON(t *testing.T, path, token string, body, out any) {
	t.Helper()
	l.request(t, http.MethodPost, path, token, body, out)
}

func (l *saltLinker) mintEndpoint(t *testing.T, name string) linkerEndpoint {
	t.Helper()
	var device struct {
		Endpoint string `json:"endpoint"`
	}
	l.postJSON(t, "/api/collections/devices/records", l.adminToken, map[string]any{
		"user": l.userID,
		"name": name,
	}, &device)
	if device.Endpoint == "" {
		t.Fatal("device record has no endpoint")
	}
	var endpoint struct {
		Token string `json:"token"`
	}
	l.request(t, http.MethodGet, "/api/collections/endpoints/records/"+device.Endpoint, l.adminToken, nil, &endpoint)
	if endpoint.Token == "" {
		t.Fatal("endpoint record has no token")
	}
	return linkerEndpoint{
		id:      device.Endpoint,
		linkURL: fmt.Sprintf("%s/api/salt/link/%s/%s", l.wsURL, device.Endpoint, endpoint.Token),
		whipURL: fmt.Sprintf("%s/api/salt/whip/%s", l.wsURL, device.Endpoint),
	}
}

func TestSaltLinkerDirectPolicies(t *testing.T) {
	l := startSaltLinker(t)
	ep := l.mintEndpoint(t, "policy-device")
	hostID, visitorID := deviceTestIdentities(t)

	var mode atomic.Int32 // 0=relay_only, 1=no direct handler, 2=auto
	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	defer deviceCancel()
	deviceHandler := func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 5 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		})
		if err != nil {
			return
		}
		defer sess.Close()
		errs := make(chan error, 1)
		go serveEcho(hctx, sess, errs)
		switch mode.Load() {
		case 0:
			_ = RunDirect(hctx, sess, false, DirectConfig{Policy: PolicyRelayOnly})
		case 1:
			<-sess.Done()
		default:
			_ = RunDirect(hctx, sess, false, DirectConfig{
				Policy:          PolicyAuto,
				IncludeLoopback: true,
				Timeout:         10 * time.Second,
				RetryMin:        50 * time.Millisecond,
				RetryMax:        200 * time.Millisecond,
			})
		}
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(deviceCtx, DeviceConfig{
			LinkURL:    ep.linkURL,
			Handler:    deviceHandler,
			BackoffMin: 50 * time.Millisecond,
			BackoffMax: 200 * time.Millisecond,
		})
	}()

	dialCfg := tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 5 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	}
	// Wait for the device link to appear before exercising policies.
	waitDialReady := func() *tunnel.Session {
		deadline := time.Now().Add(8 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			sess, err := DialFailover(ctx, []string{ep.whipURL}, dialCfg)
			cancel()
			if err == nil {
				return sess
			}
			if time.Now().After(deadline) {
				t.Fatalf("device did not connect to real salt-linker: %v", err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	t.Run("relay_only", func(t *testing.T) {
		mode.Store(0)
		sess := waitDialReady()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- RunDirect(ctx, sess, true, DirectConfig{Policy: PolicyRelayOnly})
		}()
		time.Sleep(300 * time.Millisecond)
		if sess.DirectActive() {
			t.Fatal("relay_only activated direct transport")
		}
		echoOverSession(t, sess, "real-relay-only")
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("RunDirect relay_only did not stop")
		}
		_ = sess.Close()
	})

	t.Run("direct_only_failure", func(t *testing.T) {
		mode.Store(1)
		sess := waitDialReady()
		err := RunDirect(context.Background(), sess, true, DirectConfig{
			Policy:          PolicyDirectOnly,
			IncludeLoopback: true,
			Timeout:         400 * time.Millisecond,
		})
		if err == nil {
			t.Fatal("direct_only succeeded without peer direct support")
		}
		select {
		case <-sess.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("direct_only failure did not close session")
		}
	})

	t.Run("auto_retry", func(t *testing.T) {
		mode.Store(2)
		var attempts atomic.Int32
		old := connectDirectAttempt
		connectDirectAttempt = func(ctx context.Context, s *tunnel.Session, offerer bool, cfg DirectConfig) error {
			if offerer && attempts.Add(1) == 1 {
				return errors.New("synthetic first attempt failure")
			}
			return old(ctx, s, offerer, cfg)
		}
		defer func() { connectDirectAttempt = old }()

		sess := waitDialReady()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- RunDirect(ctx, sess, true, DirectConfig{
				Policy:          PolicyAuto,
				IncludeLoopback: true,
				Timeout:         10 * time.Second,
				RetryMin:        50 * time.Millisecond,
				RetryMax:        200 * time.Millisecond,
			})
		}()
		waitForCondition(t, 10*time.Second, func() bool {
			return sess.DirectActive()
		}, "auto policy did not upgrade through real salt-linker")
		echoOverSession(t, sess, "real-auto-retry")
		waitForCondition(t, 5*time.Second, func() bool {
			return sess.RelayClosed()
		}, "relay did not close after direct traffic")
		if attempts.Load() < 2 {
			t.Fatalf("attempts = %d, want >= 2", attempts.Load())
		}
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("RunDirect auto did not stop")
		}
		_ = sess.Close()
	})

	deviceCancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}

func TestSaltLinkerMultiLinkerFailover(t *testing.T) {
	l1 := startSaltLinker(t)
	l2 := startSaltLinker(t)
	ep1 := l1.mintEndpoint(t, "multi-device-1")
	ep2 := l2.mintEndpoint(t, "multi-device-2")
	offline := l1.mintEndpoint(t, "offline-device")
	hostID, visitorID := deviceTestIdentities(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURLs:   []string{ep1.linkURL, ep2.linkURL},
			Handler:    echoDeviceHandler(hostID, visitorID),
			BackoffMin: 50 * time.Millisecond,
			BackoffMax: 200 * time.Millisecond,
		})
	}()

	dialCfg := tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 5 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	}
	dialUntilReady := func(whipURL string) *tunnel.Session {
		deadline := time.Now().Add(8 * time.Second)
		for {
			dctx, dcancel := context.WithTimeout(context.Background(), time.Second)
			sess, err := DialFailover(dctx, []string{whipURL}, dialCfg)
			dcancel()
			if err == nil {
				return sess
			}
			if time.Now().After(deadline) {
				t.Fatalf("real salt-linker whip %s not ready: %v", whipURL, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	s1 := dialUntilReady(ep1.whipURL)
	echoOverSession(t, s1, "first-linker")
	_ = s1.Close()
	s2 := dialUntilReady(ep2.whipURL)
	echoOverSession(t, s2, "second-linker")
	_ = s2.Close()

	// The offline endpoint on the first real linker fails (device offline)
	// and DialFailover moves to the second linker.
	failoverCtx, failoverCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer failoverCancel()
	sess, err := DialFailover(failoverCtx, []string{offline.whipURL, ep2.whipURL}, dialCfg)
	if err != nil {
		t.Fatalf("DialFailover across real linkers: %v", err)
	}
	defer sess.Close()
	echoOverSession(t, sess, "real-failover")

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}

func TestSaltLinkerManagerRecovery(t *testing.T) {
	l := startSaltLinker(t)
	ep := l.mintEndpoint(t, "recovery-device")
	hostID, visitorID := deviceTestIdentities(t)

	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	defer deviceCancel()
	deviceHandler := func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 5 * time.Second,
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
			RetryMin:        50 * time.Millisecond,
			RetryMax:        200 * time.Millisecond,
		})
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(deviceCtx, DeviceConfig{
			LinkURL:    ep.linkURL,
			Handler:    deviceHandler,
			BackoffMin: 50 * time.Millisecond,
			BackoffMax: 200 * time.Millisecond,
		})
	}()

	mgr, err := NewManager(ManagerConfig{
		WhipURLs: []string{ep.whipURL},
		Dial: tunnel.DialConfig{
			Identity:         visitorID,
			PeerPublic:       hostID.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 5 * time.Second,
			Session:          tunnel.SessionConfig{IdleTimeout: -1},
		},
		Direct: DirectConfig{
			Policy:          PolicyAuto,
			IncludeLoopback: true,
			Timeout:         10 * time.Second,
			RetryMin:        50 * time.Millisecond,
			RetryMax:        200 * time.Millisecond,
		},
		Offerer:      true,
		ReconnectMin: 100 * time.Millisecond,
		ReconnectMax: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	managerCtx, managerCancel := context.WithCancel(context.Background())
	defer managerCancel()
	runDone := make(chan error, 1)
	go func() { runDone <- mgr.Run(managerCtx) }()

	firstCtx, firstCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sess1, err := mgr.Session(firstCtx)
	firstCancel()
	if err != nil {
		t.Fatalf("manager.Session (first): %v", err)
	}
	waitForCondition(t, 10*time.Second, func() bool {
		return sess1.DirectActive()
	}, "first session did not upgrade over real salt-linker")
	echoOverSession(t, sess1, "real-before-drop")
	waitForCondition(t, 5*time.Second, func() bool {
		return sess1.RelayClosed()
	}, "first session relay did not close")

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

	secondCtx, secondCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sess2, err := mgr.Session(secondCtx)
	secondCancel()
	if err != nil {
		t.Fatalf("manager.Session (second): %v", err)
	}
	if sess2 == sess1 {
		t.Fatal("manager returned the dead session after reconnect")
	}
	waitForCondition(t, 10*time.Second, func() bool {
		return sess2.DirectActive()
	}, "recovered session did not upgrade to direct")
	echoOverSession(t, sess2, "real-after-recovery")
	waitForCondition(t, 5*time.Second, func() bool {
		return sess2.RelayClosed()
	}, "recovered session relay did not close")

	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Manager.Run err = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Manager.Run did not stop")
	}
	deviceCancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}
