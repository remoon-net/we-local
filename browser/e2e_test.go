//go:build !js

package browser

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/shynome/websocket"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

type browserMockLinker struct {
	mu    sync.Mutex
	links map[string]*yamux.Session
	srv   *httptest.Server
	wsURL string
}

func newBrowserMockLinker(t *testing.T) *browserMockLinker {
	t.Helper()
	m := &browserMockLinker{links: make(map[string]*yamux.Session)}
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
		cfg := yamux.DefaultConfig()
		cfg.LogOutput = io.Discard
		sess, err := yamux.Client(netConn, cfg)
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
		m.mu.Lock()
		for _, sess := range m.links {
			_ = sess.Close()
		}
		m.links = make(map[string]*yamux.Session)
		m.mu.Unlock()
		m.srv.Close()
	})
	return m
}

func (m *browserMockLinker) waitLink(t *testing.T, ep string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		m.mu.Lock()
		sess := m.links[ep]
		m.mu.Unlock()
		if sess != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("device link %q did not appear", ep)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func serveBrowserEcho(ctx context.Context, sess *tunnel.Session, errs chan<- error) {
	for {
		stream, err := sess.AcceptStream(ctx)
		if err != nil {
			return
		}
		go func(s net.Conn) {
			defer s.Close()
			if _, err := io.Copy(s, s); err != nil && ctx.Err() == nil {
				select {
				case <-sess.Done():
					return
				default:
				}
				select {
				case errs <- err:
				default:
				}
			}
		}(stream)
	}
}

func buildBrowserWasm(t *testing.T) (dir string) {
	t.Helper()
	dir = t.TempDir()
	cmd := exec.Command("go", "build", "-o", filepath.Join(dir, "main.wasm"), "./browser/cmd/wellnet-wasm")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "GOOS=js", "GOARCH=wasm")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build wasm: %v\n%s", err, out)
	}

	gorootOut, err := exec.Command("go", "env", "GOROOT").Output()
	if err != nil {
		t.Fatalf("go env GOROOT: %v", err)
	}
	goroot := strings.TrimSpace(string(gorootOut))
	wasmExec := filepath.Join(goroot, "lib", "wasm", "wasm_exec.js")
	if _, err := os.Stat(wasmExec); err != nil {
		wasmExec = filepath.Join(goroot, "misc", "wasm", "wasm_exec.js")
	}
	if err := copyFile(wasmExec, filepath.Join(dir, "wasm_exec.js")); err != nil {
		t.Fatalf("copy wasm_exec.js: %v", err)
	}

	indexHTML := `<!doctype html>
<html><head><meta charset="utf-8"><title>well-net wasm</title></head>
<body>
<script src="wasm_exec.js"></script>
<script>
  const go = new Go();
  WebAssembly.instantiateStreaming(fetch("main.wasm"), go.importObject)
    .then((result) => { go.run(result.instance); })
    .catch((err) => { window.__wellnetResult = JSON.stringify({ ok: false, error: "wasm load: " + err }); });
</script>
</body></html>
`
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte(indexHTML), 0o600); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
	return dir
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func TestBrowserConnectViaRelayAndSwitchToDirect(t *testing.T) {
	dir := buildBrowserWasm(t)

	fileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			name = "index.html"
		}
		if strings.Contains(name, "..") {
			http.Error(w, "bad path", http.StatusBadRequest)
			return
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		switch name {
		case "main.wasm":
			w.Header().Set("Content-Type", "application/wasm")
		case "wasm_exec.js":
			w.Header().Set("Content-Type", "text/javascript")
		case "index.html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(fileSrv.Close)

	m := newBrowserMockLinker(t)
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

	deviceErrs := make(chan error, 16)
	var pskMu sync.Mutex
	var storedPSK []byte
	getPSK := func() []byte {
		pskMu.Lock()
		defer pskMu.Unlock()
		return append([]byte(nil), storedPSK...)
	}
	setPSK := func(psk []byte) {
		pskMu.Lock()
		storedPSK = append([]byte(nil), psk...)
		pskMu.Unlock()
	}
	handler := func(hctx context.Context, c carrier.Carrier) {
		acceptCfg := tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 10 * time.Second,
		}
		if psk := getPSK(); len(psk) > 0 {
			acceptCfg.PSK = psk
		} else {
			acceptCfg.PairingCode = "123456"
		}
		sess, err := tunnel.Accept(hctx, c, acceptCfg)
		if err != nil {
			select {
			case deviceErrs <- err:
			default:
			}
			return
		}
		defer sess.Close()
		go serveBrowserEcho(hctx, sess, deviceErrs)
		if !sess.HasPSK() {
			psk, err := tunnel.GeneratePSK()
			if err != nil {
				select {
				case deviceErrs <- err:
				default:
				}
				return
			}
			if err := sess.SendPSK(hctx, psk); err != nil {
				select {
				case deviceErrs <- fmt.Errorf("device SendPSK: %w", err):
				default:
				}
				return
			}
			setPSK(psk)
		}
		err = relay.RunDirect(hctx, sess, false, relay.DirectConfig{
			IncludeLoopback: true,
			Policy:          relay.PolicyAuto,
			Timeout:         20 * time.Second,
			RetryMin:        50 * time.Millisecond,
			RetryMax:        200 * time.Millisecond,
		})
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.ErrClosedPipe) {
			select {
			case deviceErrs <- fmt.Errorf("device RunDirect: %w", err):
			default:
			}
		}
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- relay.ServeDevice(ctx, relay.DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    handler,
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	query := url.Values{}
	query.Set("whip", m.wsURL+"/api/salt/whip/ep1")
	query.Set("host", hex.EncodeToString(hostID.Public))
	query.Set("priv", hex.EncodeToString(visitorID.Private))
	query.Set("pub", hex.EncodeToString(visitorID.Public))
	query.Set("code", "123456")
	pageURL := fileSrv.URL + "/index.html?" + query.Encode()

	runCtx, runCancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer runCancel()
	node := exec.CommandContext(runCtx, "node", "e2e/run.mjs", pageURL)
	out, runErr := node.CombinedOutput()
	if runCtx.Err() != nil {
		t.Fatalf("playwright e2e timed out: %v\n%s", runCtx.Err(), out)
	}

	var payload struct {
		Result map[string]any `json:"result"`
		Phase  string         `json:"phase"`
		Logs   []string       `json:"logs"`
		Error  string         `json:"error"`
	}
	found := false
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "__RESULT__") {
			continue
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "__RESULT__")), &payload); err != nil {
			t.Fatalf("parse playwright result: %v\n%s", err, out)
		}
		found = true
	}
	if !found {
		t.Fatalf("no result marker in playwright output (err=%v):\n%s", runErr, out)
	}
	for _, key := range []string{
		"ok", "firstPairing", "relayEcho", "pskReceived", "hasPSK",
		"directActive", "directPayload", "postSwitch", "relayClosed",
		"reconnected", "reconnectEcho", "reconnectDirectActive", "reconnectPostSwitch", "reconnectRelayClosed", "reconnectPSKActive",
	} {
		if payload.Result[key] != true {
			t.Fatalf("result[%s] = %v; full result=%v logs=%v output=%s", key, payload.Result[key], payload.Result, payload.Logs, out)
		}
	}
	if runErr != nil {
		t.Fatalf("playwright e2e exited with error: %v\n%s", runErr, out)
	}

	select {
	case err := <-deviceErrs:
		t.Fatalf("device error: %v", err)
	default:
	}

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}
