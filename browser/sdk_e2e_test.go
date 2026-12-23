//go:build !js

package browser

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/gateway"
	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

func buildSDKWasm(t *testing.T) (dir string) {
	t.Helper()
	dir = t.TempDir()
	cmd := exec.Command("go", "build", "-o", filepath.Join(dir, "welocal.wasm"), "./sdk/cmd/welocal-wasm")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "GOOS=js", "GOARCH=wasm")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build sdk wasm: %v\n%s", err, out)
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
	if err := copyFile(filepath.Join("..", "sdk", "js", "index.js"), filepath.Join(dir, "index.js")); err != nil {
		t.Fatalf("copy sdk/js/index.js: %v", err)
	}
	if err := copyFile(filepath.Join("..", "sdk", "js", "wrtc-polyfill.js"), filepath.Join(dir, "wrtc-polyfill.js")); err != nil {
		t.Fatalf("copy sdk/js/wrtc-polyfill.js: %v", err)
	}
	return dir
}

func TestSDKBrowserFetchAndListen(t *testing.T) {
	dir := buildSDKWasm(t)

	m := newBrowserMockLinker(t)
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	jsHostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate js host identity: %v", err)
	}
	jsVisitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate js visitor identity: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hostNode, err := gateway.NewNode(gateway.NodeConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				w.Header().Set("X-Echo-Header", r.Header.Get("X-Test"))
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, "%s %s %s", r.Method, r.URL.RequestURI(), body)
			}),
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	deviceErr := make(chan error, 1)
	go func() {
		deviceErr <- relay.ServeDevice(ctx, relay.DeviceConfig{
			LinkURL: m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler: func(hctx context.Context, c carrier.Carrier) {
				sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
					Identity:         hostID,
					PeerPublic:       visitorID.Public,
					PairingCode:      "123456",
					TransportMode:    tunnel.TransportRelay,
					HandshakeTimeout: 10 * time.Second,
					Session:          tunnel.SessionConfig{IdleTimeout: -1},
				})
				if err != nil {
					return
				}
				defer sess.Close()
				sctx, scancel := context.WithCancel(hctx)
				defer scancel()
				go func() {
					_ = relay.RunDirect(sctx, sess, false, relay.DirectConfig{Policy: relay.PolicyRelayOnly})
				}()
				_ = hostNode.ServeSession(sctx, sess)
			},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	pageConfig := map[string]any{
		"peerAlice": map[string]any{
			"identity":     map[string]string{"private": hex.EncodeToString(visitorID.Private), "public": hex.EncodeToString(visitorID.Public)},
			"peerPublic":   hex.EncodeToString(hostID.Public),
			"pairingCode":  "123456",
			"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep1"},
			"reconnectMin": 20,
			"reconnectMax": 100,
		},
		"hostPeer": map[string]any{
			"identity":    map[string]string{"private": hex.EncodeToString(jsHostID.Private), "public": hex.EncodeToString(jsHostID.Public)},
			"peerPublic":  hex.EncodeToString(jsVisitorID.Public),
			"pairingCode": "123456",
		},
		"visitorPeer": map[string]any{
			"identity":     map[string]string{"private": hex.EncodeToString(jsVisitorID.Private), "public": hex.EncodeToString(jsVisitorID.Public)},
			"peerPublic":   hex.EncodeToString(jsHostID.Public),
			"pairingCode":  "123456",
			"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep-js"},
			"reconnectMin": 20,
			"reconnectMax": 100,
		},
		"device": map[string]any{
			"linkURLs": []string{
				m.wsURL + "/api/salt/link/ep-js/token-ep-js",
				"ssh://user:pass@127.0.0.1:22/80/127.0.0.1",
			},
			"backoffMin": 20,
			"backoffMax": 50,
		},
	}
	cfgJSON, err := json.Marshal(pageConfig)
	if err != nil {
		t.Fatalf("marshal page config: %v", err)
	}

	indexHTML := `<!doctype html>
<html><head><meta charset="utf-8"><title>we-local sdk</title></head>
<body>
<script>
window.__welocalConfig = ` + string(cfgJSON) + `;
window.__welocalPhase = "boot";
setTimeout(() => {
  if (typeof window.__welocalResult !== "string") {
    window.__welocalResult = JSON.stringify({ ok: false, error: "page timeout at phase " + window.__welocalPhase });
  }
}, 35000);
</script>
<script type="module">
import { create } from "./index.js";
const out = { ok: false };
const phase = (p) => { window.__welocalPhase = p; };
try {
    const cfg = window.__welocalConfig;
    phase("wasm-loading");
    const node = await create({
      profiles: { relayOnly: { direct: { policy: "relay_only" }, transportMode: "relay" } },
    defaultProfile: "relayOnly",
      peers: { alice: cfg.peerAlice },
    });
    phase("net-connected");
    const res = await node.fetch("http://echo.alice.we.localhost:8080/hello?x=1", {
      method: "POST",
      headers: { "X-Test": "from-js" },
      body: "js-body",
    });
    phase("fetch-done");
    out.fetchStatus = res.status;
    out.fetchHeader = res.headers.get("x-echo-header") || "";
    out.fetchText = await res.text();
    await node.close();
    phase("net-closed");

    const host = await create({
      profiles: { relayOnly: { direct: { policy: "relay_only" }, transportMode: "relay" } },
    defaultProfile: "relayOnly",
      device: {
        ...cfg.device,
        services: {
          js: async (req) => new Response(
            "js:" + req.method + ":" + new URL(req.url).pathname + ":" + await req.text(),
            { status: 201, headers: { "x-js": "yes" } },
          ),
        },
      },
      peers: { bob: cfg.hostPeer },
    });
    phase("listen-started");
    const visitor = await create({
      profiles: { relayOnly: { direct: { policy: "relay_only" }, transportMode: "relay" } },
    defaultProfile: "relayOnly",
      peers: { bob: cfg.visitorPeer },
    });
    phase("net2-connected");
    const res2 = await visitor.fetch("http://js.bob.we.localhost/test", {
      method: "POST",
      body: "host-body",
    });
    phase("fetch2-done");
    out.hostStatus = res2.status;
    out.hostHeader = res2.headers.get("x-js") || "";
    phase("fetch2-body-read");
    out.hostText = await res2.text();
    phase("fetch2-body-done");
    await visitor.close();
    phase("net2-closed");
    await host.close();
    phase("host-closed");
    phase("closed");
    out.ok = true;
  } catch (err) {
    out.error = String((err && err.stack) || err);
  }
  window.__welocalResult = JSON.stringify(out);
</script>
</body></html>
`
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte(indexHTML), 0o600); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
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
		case "welocal.wasm":
			w.Header().Set("Content-Type", "application/wasm")
		case "wasm_exec.js", "index.js":
			w.Header().Set("Content-Type", "text/javascript")
		case "index.html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(fileSrv.Close)

	query := url.Values{}
	query.Set("_", "1")
	pageURL := fileSrv.URL + "/index.html?" + query.Encode()

	runCtx, runCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer runCancel()
	node := exec.CommandContext(runCtx, "node", "e2e/run.mjs", pageURL)
	out, runErr := node.CombinedOutput()
	if runCtx.Err() != nil {
		t.Fatalf("playwright sdk e2e timed out: %v\n%s", runCtx.Err(), out)
	}
	var payload struct {
		Result map[string]any `json:"result"`
		Phase  string         `json:"phase"`
		Logs   []string       `json:"logs"`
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
	if payload.Result["ok"] != true {
		t.Fatalf("sdk e2e failed: result=%v logs=%v output=%s", payload.Result, payload.Logs, out)
	}
	if payload.Result["fetchStatus"] != float64(http.StatusCreated) {
		t.Fatalf("fetchStatus = %v, want 201", payload.Result["fetchStatus"])
	}
	if payload.Result["fetchHeader"] != "from-js" {
		t.Fatalf("fetchHeader = %v", payload.Result["fetchHeader"])
	}
	if payload.Result["fetchText"] != "POST /hello?x=1 js-body" {
		t.Fatalf("fetchText = %v", payload.Result["fetchText"])
	}
	if payload.Result["hostStatus"] != float64(http.StatusCreated) {
		t.Fatalf("hostStatus = %v, want 201", payload.Result["hostStatus"])
	}
	if payload.Result["hostHeader"] != "yes" {
		t.Fatalf("hostHeader = %v", payload.Result["hostHeader"])
	}
	if payload.Result["hostText"] != "js:POST:/test:host-body" {
		t.Fatalf("hostText = %v", payload.Result["hostText"])
	}
	if logs := strings.Join(payload.Logs, "\n"); !strings.Contains(logs, "ssh link is not supported") {
		t.Fatalf("browser logs missing ssh link warning: %v", payload.Logs)
	}
	if runErr != nil {
		t.Fatalf("playwright sdk e2e exited with error: %v\n%s", runErr, out)
	}

	cancel()
	select {
	case err := <-deviceErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}
