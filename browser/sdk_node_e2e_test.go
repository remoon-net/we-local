//go:build !js

package browser

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

func startSDKGoHost(t *testing.T, ctx context.Context, m *browserMockLinker, ep string) (hostID, visitorID tunnel.Identity) {
	t.Helper()
	var err error
	hostID, err = tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err = tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	node, err := gateway.NewNode(gateway.NodeConfig{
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
	go func() {
		_ = relay.ServeDevice(ctx, relay.DeviceConfig{
			LinkURL: m.wsURL + "/api/salt/link/" + ep + "/token-" + ep,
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
				_ = node.ServeSession(sctx, sess)
			},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, ep, 2*time.Second)
	return hostID, visitorID
}

func TestSDKNodeFetchAndListen(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skipf("node not available: %v", err)
	}
	dir := buildSDKWasm(t)

	m := newBrowserMockLinker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hostID, visitorID := startSDKGoHost(t, ctx, m, "ep1")

	jsHostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate js host identity: %v", err)
	}
	jsVisitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate js visitor identity: %v", err)
	}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "ok")
		_, _ = fmt.Fprintf(w, "upstream:%s", r.URL.RequestURI())
	}))
	t.Cleanup(backend.Close)
	pageConfig := map[string]any{
		"visitor1Identity": map[string]string{"private": hex.EncodeToString(visitorID.Private), "public": hex.EncodeToString(visitorID.Public)},
		"friend1": map[string]any{
			"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep1"},
			"peerPublic":   hex.EncodeToString(hostID.Public),
			"pairingCode":  "123456",
			"reconnectMin": 20,
			"reconnectMax": 100,
		},
		"jsHostIdentity":    map[string]string{"private": hex.EncodeToString(jsHostID.Private), "public": hex.EncodeToString(jsHostID.Public)},
		"jsVisitorIdentity": map[string]string{"private": hex.EncodeToString(jsVisitorID.Private), "public": hex.EncodeToString(jsVisitorID.Public)},
		"friend2": map[string]any{
			"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep-node"},
			"peerPublic":   hex.EncodeToString(jsHostID.Public),
			"pairingCode":  "123456",
			"reconnectMin": 20,
			"reconnectMax": 100,
		},
		"device": map[string]any{
			"linkURLs":      []string{m.wsURL + "/api/salt/link/ep-node/token-ep-node"},
			"peers":         map[string]any{"visitor": map[string]any{"public": hex.EncodeToString(jsVisitorID.Public), "pairingCode": "123456"}},
			"transportMode": "relay",
			"backoffMin":    20,
			"backoffMax":    50,
		},
		"upstreamURL": backend.URL,
	}
	cfgJSON, err := json.Marshal(pageConfig)
	if err != nil {
		t.Fatalf("marshal node config: %v", err)
	}

	script := `import fs from 'node:fs';
import path from 'node:path';
import util from 'node:util';
const dir = process.argv[2];
const cfg = JSON.parse(process.argv[3]);
globalThis.fs = fs;
globalThis.path = path;
globalThis.TextEncoder = util.TextEncoder;
globalThis.TextDecoder = util.TextDecoder;
if (!globalThis.performance) globalThis.performance = performance;
const wasmExec = fs.readFileSync(path.join(dir, 'wasm_exec.js'), 'utf8');
(0, eval)(wasmExec);
const go = new Go();
const bytes = fs.readFileSync(path.join(dir, 'sdk.wasm'));
const { instance } = await WebAssembly.instantiate(bytes, go.importObject);
go.run(instance);
const out = { ok: false };
try {
  while (!globalThis.WellNet) { await new Promise((r) => setTimeout(r, 1)); }
  const node = await WellNet.create({
    identity: cfg.visitor1Identity,
    direct: { policy: "relay_only" },
    friends: { alice: cfg.friend1 },
  });
  const res = await node.fetch("http://echo.alice.well.localhost:8080/hello?x=1", {
    method: "POST",
    headers: { "X-Test": "from-node" },
    body: "node-body",
  });
  out.fetchStatus = res.status;
  out.fetchHeader = res.headers.get("x-echo-header") || "";
  out.fetchText = await res.text();
  await node.close();

  const host = await WellNet.create({
    identity: cfg.jsHostIdentity,
    direct: { policy: "relay_only" },
    device: {
      ...cfg.device,
      services: {
        js: async (req) => new Response(
          "node:" + req.method + ":" + new URL(req.url).pathname + ":" + await req.text(),
          { status: 201, headers: { "x-js": "yes" } },
        ),
        up: cfg.upstreamURL,
      },
    },
    friends: {
      bob: { ...cfg.friend2, identity: cfg.jsVisitorIdentity },
    },
  });
  const res2 = await host.fetch("http://js.bob.well.localhost/test", {
    method: "POST",
    body: "node-host-body",
  });
  out.hostStatus = res2.status;
  out.hostHeader = res2.headers.get("x-js") || "";
  out.hostText = await res2.text();
  const res3 = await host.fetch("http://up.bob.well.localhost/path?q=1");
  out.upStatus = res3.status;
  out.upHeader = res3.headers.get("x-upstream") || "";
  out.upText = await res3.text();
  await host.close();
  out.ok = true;
} catch (err) {
  out.error = String((err && err.stack) || err);
}
console.log("__RESULT__" + JSON.stringify(out));
process.exit(out.ok ? 0 : 1);
`
	scriptPath := filepath.Join(dir, "run.mjs")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write node script: %v", err)
	}

	runCtx, runCancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer runCancel()
	cmd := exec.CommandContext(runCtx, "node", scriptPath, dir, string(cfgJSON))
	out, runErr := cmd.CombinedOutput()
	if runCtx.Err() != nil {
		t.Fatalf("node sdk e2e timed out: %v\n%s", runCtx.Err(), out)
	}
	var result map[string]any
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "__RESULT__") {
			continue
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "__RESULT__")), &result); err != nil {
			t.Fatalf("parse node result: %v\n%s", err, out)
		}
	}
	if result == nil {
		t.Fatalf("no result marker in node output (err=%v):\n%s", runErr, out)
	}
	if result["ok"] != true {
		t.Fatalf("node sdk e2e failed: result=%v", result)
	}
	if result["fetchStatus"] != float64(http.StatusCreated) || result["fetchHeader"] != "from-node" || result["fetchText"] != "POST /hello?x=1 node-body" {
		t.Fatalf("node fetch result mismatch: %v", result)
	}
	if result["hostStatus"] != float64(http.StatusCreated) || result["hostHeader"] != "yes" || result["hostText"] != "node:POST:/test:node-host-body" {
		t.Fatalf("node host result mismatch: %v", result)
	}
	if result["upStatus"] != float64(http.StatusOK) || result["upHeader"] != "ok" || result["upText"] != "upstream:/path?q=1" {
		t.Fatalf("node upstream result mismatch: %v", result)
	}
	if runErr != nil {
		t.Fatalf("node exited with error: %v\n%s", runErr, out)
	}
	cancel()
}
