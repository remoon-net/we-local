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
	"sync/atomic"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/gateway"
	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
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
			"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep-node"},
			"reconnectMin": 20,
			"reconnectMax": 100,
		},
		"device": map[string]any{
			"linkURLs":   []string{m.wsURL + "/api/salt/link/ep-node/token-ep-node"},
			"backoffMin": 20,
			"backoffMax": 50,
		},
		"upstreamURL": backend.URL,
	}
	cfgJSON, err := json.Marshal(pageConfig)
	if err != nil {
		t.Fatalf("marshal node config: %v", err)
	}

	script := `import path from 'node:path';
import { pathToFileURL } from 'node:url';
const dir = process.argv[2];
const cfg = JSON.parse(process.argv[3]);
const { create } = await import(pathToFileURL(path.join(dir, 'index.js')).href);
const out = { ok: false };
try {
  const node = await create({
    profiles: { relayOnly: { direct: { policy: "relay_only" } } },
    defaultProfile: "relayOnly",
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
    peers: {
      alice: cfg.peerAlice,
      bob: cfg.hostPeer,
    },
  });
  const res = await node.fetch("http://echo.alice.we.localhost:8080/hello?x=1", {
    method: "POST",
    headers: { "X-Test": "from-node" },
    body: "node-body",
  });
  out.fetchStatus = res.status;
  out.fetchHeader = res.headers.get("x-echo-header") || "";
  out.fetchText = await res.text();

  const visitor = await create({
    profiles: { relayOnly: { direct: { policy: "relay_only" } } },
    defaultProfile: "relayOnly",
    peers: { bob: cfg.visitorPeer },
  });
  const res2 = await visitor.fetch("http://js.bob.we.localhost/test", {
    method: "POST",
    body: "node-host-body",
  });
  out.hostStatus = res2.status;
  out.hostHeader = res2.headers.get("x-js") || "";
  out.hostText = await res2.text();
  const res3 = await visitor.fetch("http://up.bob.we.localhost/path?q=1");
  out.upStatus = res3.status;
  out.upHeader = res3.headers.get("x-upstream") || "";
  out.upText = await res3.text();
  await visitor.close();
  await node.close();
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

func nodeWrtcEnv() []string {
	var dirs []string
	if nodePath := os.Getenv("NODE_PATH"); nodePath != "" {
		dirs = append(dirs, filepath.SplitList(nodePath)...)
	}
	for _, rel := range []string{"../sdk/js/node_modules", "../node_modules"} {
		if _, err := os.Stat(filepath.Join(rel, "wrtc")); err != nil {
			continue
		}
		if abs, err := filepath.Abs(rel); err == nil {
			dirs = append(dirs, abs)
		}
	}
	env := os.Environ()
	if len(dirs) > 0 {
		env = append(env, "NODE_PATH="+strings.Join(dirs, string(os.PathListSeparator)))
	}
	return env
}

func TestSDKNodeDirect(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skipf("node not available: %v", err)
	}
	env := nodeWrtcEnv()
	check := exec.Command("node", "-e", `require.resolve("wrtc")`)
	check.Env = env
	if err := check.Run(); err != nil {
		t.Skipf("wrtc not installed: %v", err)
	}
	dir := buildSDKWasm(t)

	m := newBrowserMockLinker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}
	node, err := gateway.NewNode(gateway.NodeConfig{
		Services: map[string]http.Handler{
			"echo": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "echo:"+r.URL.RequestURI())
			}),
		},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	var directSeen atomic.Bool
	go func() {
		_ = relay.ServeDevice(ctx, relay.DeviceConfig{
			LinkURL: m.wsURL + "/api/salt/link/ep-direct/token-ep-direct",
			Handler: func(hctx context.Context, c carrier.Carrier) {
				sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
					Identity:         hostID,
					PeerPublic:       visitorID.Public,
					PairingCode:      "123456",
					TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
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
					_ = node.ServeSession(sctx, sess)
				}()
				go func() {
					ticker := time.NewTicker(50 * time.Millisecond)
					defer ticker.Stop()
					for {
						select {
						case <-sctx.Done():
							return
						case <-ticker.C:
							if sess.DirectActive() {
								directSeen.Store(true)
								return
							}
						}
					}
				}()
				_ = relay.RunDirect(sctx, sess, false, relay.DirectConfig{
					IncludeLoopback: true,
					Policy:          relay.PolicyAuto,
					Timeout:         20 * time.Second,
					RetryMin:        50 * time.Millisecond,
					RetryMax:        200 * time.Millisecond,
				})
			},
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep-direct", 2*time.Second)

	cfg := map[string]any{
		"profiles": map[string]any{
			"default": map[string]any{
				"direct": map[string]any{
					"includeLoopback": true,
					"timeout":         20000,
					"retryMin":        50,
					"retryMax":        200,
				},
			},
		},
		"peers": map[string]any{
			"alice": map[string]any{
				"identity":     map[string]string{"private": hex.EncodeToString(visitorID.Private), "public": hex.EncodeToString(visitorID.Public)},
				"peerPublic":   hex.EncodeToString(hostID.Public),
				"pairingCode":  "123456",
				"whipURLs":     []string{m.wsURL + "/api/salt/whip/ep-direct"},
				"reconnectMin": 20,
				"reconnectMax": 100,
			},
		},
	}
	cfgJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal node config: %v", err)
	}

	script := `import path from 'node:path';
import { pathToFileURL } from 'node:url';
const dir = process.argv[2];
const cfg = JSON.parse(process.argv[3]);
import { createRequire } from 'node:module';
if (!globalThis.window) globalThis.window = globalThis;
const wrtc = createRequire(import.meta.url)('wrtc');
for (const key of Object.keys(wrtc)) {
  if (!(key in globalThis)) globalThis[key] = wrtc[key];
}
const { create } = await import(pathToFileURL(path.join(dir, 'index.js')).href);
const out = { ok: false };
try {
  const node = await create(cfg);
  out.webrtc = typeof globalThis.RTCPeerConnection === 'function';
  for (let i = 0; i < 25; i++) {
    const res = await node.fetch("http://echo.alice.we.localhost:8080/direct?i=" + i);
    out.status = res.status;
    out.text = await res.text();
    await new Promise((r) => setTimeout(r, 100));
  }
  await node.close();
  out.ok = true;
} catch (err) {
  out.error = String((err && err.stack) || err);
}
console.log("__RESULT__" + JSON.stringify(out));
process.exit(out.ok ? 0 : 1);
`
	scriptPath := filepath.Join(dir, "run-direct.mjs")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write node script: %v", err)
	}

	runCtx, runCancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer runCancel()
	cmd := exec.CommandContext(runCtx, "node", scriptPath, dir, string(cfgJSON))
	cmd.Env = env
	out, runErr := cmd.CombinedOutput()
	if runCtx.Err() != nil {
		t.Fatalf("node direct e2e timed out: %v\n%s", runCtx.Err(), out)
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
		t.Fatalf("node direct e2e failed: result=%v\n%s", result, out)
	}
	if result["webrtc"] != true {
		t.Fatalf("node pre-polyfill did not install RTCPeerConnection: %v", result)
	}
	if result["status"] != float64(http.StatusOK) || result["text"] != "echo:/direct?i=24" {
		t.Fatalf("node fetch result mismatch: %v", result)
	}
	if !directSeen.Load() {
		t.Fatalf("direct transport was not established in Node\n%s", out)
	}
	cancel()
}

func nodeEnvWithoutWrtc() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "NODE_PATH=") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

func TestSDKNodeRejectsDirectWithoutWrtc(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skipf("node not available: %v", err)
	}
	dir := buildSDKWasm(t)

	script := `import path from 'node:path';
import { pathToFileURL } from 'node:url';
const dir = process.argv[2];
const { create } = await import(pathToFileURL(path.join(dir, 'index.js')).href);
async function check(profile) {
  try {
    await create({ profiles: { default: profile }, peers: {} });
    return "";
  } catch (err) {
    return String((err && err.message) || err);
  }
}
const out = { ok: false };
out.autoError = await check({});
out.directError = await check({ direct: { policy: "direct_only" } });
out.relayError = await check({ direct: { policy: "relay_only" } });
out.ok =
  out.autoError.includes("requires WebRTC direct transport") &&
  out.directError.includes("requires WebRTC direct transport") &&
  !out.relayError.includes("requires WebRTC direct transport") &&
  out.relayError.includes("peers object is empty");
console.log("__RESULT__" + JSON.stringify(out));
process.exit(out.ok ? 0 : 1);
`
	scriptPath := filepath.Join(dir, "run-no-wrtc.mjs")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write node script: %v", err)
	}

	runCtx, runCancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer runCancel()
	cmd := exec.CommandContext(runCtx, "node", scriptPath, dir)
	cmd.Dir = dir
	cmd.Env = nodeEnvWithoutWrtc()
	out, runErr := cmd.CombinedOutput()
	if runCtx.Err() != nil {
		t.Fatalf("node no-wrtc test timed out: %v\n%s", runCtx.Err(), out)
	}
	if runErr != nil {
		t.Fatalf("node no-wrtc test failed: %v\n%s", runErr, out)
	}
	if !strings.Contains(string(out), `"ok":true`) {
		t.Fatalf("expected create rejection without wrtc:\n%s", out)
	}
}
