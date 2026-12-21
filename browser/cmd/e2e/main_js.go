//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
	"syscall/js"
	"time"

	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

type pageConfig struct {
	Whip    string
	HostPub []byte
	Visitor tunnel.Identity
	Code    string
}

func parseConfig() (pageConfig, error) {
	search := js.Global().Get("location").Get("search").String()
	q, err := url.ParseQuery(strings.TrimPrefix(search, "?"))
	if err != nil {
		return pageConfig{}, err
	}
	decode := func(key string) ([]byte, error) {
		v := q.Get(key)
		if v == "" {
			return nil, fmt.Errorf("missing query param %q", key)
		}
		return hex.DecodeString(v)
	}
	hostPub, err := decode("host")
	if err != nil {
		return pageConfig{}, err
	}
	priv, err := decode("priv")
	if err != nil {
		return pageConfig{}, err
	}
	pub, err := decode("pub")
	if err != nil {
		return pageConfig{}, err
	}
	cfg := pageConfig{
		Whip:    q.Get("whip"),
		HostPub: hostPub,
		Visitor: tunnel.Identity{Private: priv, Public: pub},
		Code:    q.Get("code"),
	}
	if cfg.Whip == "" {
		return pageConfig{}, fmt.Errorf("missing query param %q", "whip")
	}
	return cfg, nil
}

func setPhase(phase string) {
	js.Global().Set("__welocalPhase", js.ValueOf(phase))
}

func setResult(result map[string]any) {
	raw, err := json.Marshal(result)
	if err != nil {
		raw = []byte(`{"ok":false,"error":"marshal result failed"}`)
	}
	js.Global().Set("__welocalResult", js.ValueOf(string(raw)))
}

func main() {
	result := run()
	setResult(result)
}

func run() (result map[string]any) {
	result = map[string]any{"ok": false}
	defer func() {
		if r := recover(); r != nil {
			result = map[string]any{"ok": false, "error": fmt.Sprintf("panic: %v", r)}
		}
	}()

	cfg, err := parseConfig()
	if err != nil {
		result["error"] = err.Error()
		return result
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	directCfg := relay.DirectConfig{
		Policy:  relay.PolicyAuto,
		Timeout: 20 * time.Second,
	}

	mgr1, err := relay.NewManager(relay.ManagerConfig{
		WhipURLs: []string{cfg.Whip},
		Dial: tunnel.DialConfig{
			Identity:         cfg.Visitor,
			PeerPublic:       cfg.HostPub,
			PairingCode:      cfg.Code,
			HandshakeTimeout: 5 * time.Second,
		},
		Direct:  directCfg,
		Offerer: true,
	})
	if err != nil {
		result["error"] = "new manager: " + err.Error()
		return result
	}
	defer mgr1.Close()
	mgr1Done := make(chan struct{})
	go func() {
		_ = mgr1.Run(ctx)
		close(mgr1Done)
	}()

	setPhase("dialing")
	sess1, err := mgr1.Session(ctx)
	if err != nil {
		result["error"] = "manager session: " + err.Error()
		return result
	}
	result["sessionId"] = sess1.ID()
	result["firstPairing"] = !sess1.HasPSK()
	setPhase("relay_connected")

	if err := echoOnce(sess1, []byte("before-psk")); err != nil {
		result["error"] = "relay echo: " + err.Error()
		return result
	}
	result["relayEcho"] = true
	setPhase("relay_echo_ok")

	var psk []byte
	if err := sess1.RecvPSK(ctx, func(p []byte) error {
		psk = append([]byte(nil), p...)
		return nil
	}); err != nil {
		result["error"] = "recv psk: " + err.Error()
		return result
	}
	result["pskReceived"] = len(psk) == tunnel.PSKSize
	setPhase("psk_received")
	if err := echoOnce(sess1, []byte("after-psk")); err != nil {
		result["error"] = "post-psk echo: " + err.Error()
		return result
	}

	mgr1.Close()
	select {
	case <-mgr1Done:
	case <-ctx.Done():
		result["error"] = "first manager stop: " + ctx.Err().Error()
		return result
	}

	mgr, err := relay.NewManager(relay.ManagerConfig{
		WhipURLs: []string{cfg.Whip},
		Dial: tunnel.DialConfig{
			Identity:         cfg.Visitor,
			PeerPublic:       cfg.HostPub,
			PSK:              psk,
			HandshakeTimeout: 5 * time.Second,
		},
		Direct:  directCfg,
		Offerer: true,
	})
	if err != nil {
		result["error"] = "new psk manager: " + err.Error()
		return result
	}
	defer mgr.Close()
	go func() {
		_ = mgr.Run(ctx)
	}()

	setPhase("psk_dialing")
	sess, err := mgr.Session(ctx)
	if err != nil {
		result["error"] = "psk manager session: " + err.Error()
		return result
	}
	result["hasPSK"] = sess.HasPSK()
	setPhase("psk_connected")

	if err := echoOnce(sess, []byte("psk-relay")); err != nil {
		result["error"] = "psk relay echo: " + err.Error()
		return result
	}

	if err := waitDirect(ctx, sess); err != nil {
		result["error"] = "connect direct: " + err.Error()
		return result
	}
	result["directActive"] = sess.DirectActive()
	setPhase("direct_connected")

	payload := make([]byte, 64<<10)
	for i := range payload {
		payload[i] = byte(i * 29)
	}
	setPhase("direct_echo_start")
	if err := echoOnce(sess, payload); err != nil {
		result["error"] = "direct echo: " + err.Error()
		return result
	}
	result["directPayload"] = true
	setPhase("direct_echo_done")

	closed, err := waitRelayClosed(ctx, sess, 5*time.Second)
	if err != nil {
		result["error"] = "wait relay close: " + err.Error()
		return result
	}
	result["relayClosed"] = closed
	setPhase("direct_after_relay_wait")

	if err := echoOnce(sess, []byte("after-switch")); err != nil {
		result["error"] = "post-switch echo: " + err.Error()
		return result
	}
	result["postSwitch"] = true

	setPhase("reconnect_drop")
	sess.CloseDirect()
	if err := waitSessionDone(ctx, sess, 5*time.Second); err != nil {
		result["error"] = "drop first session: " + err.Error()
		return result
	}
	setPhase("reconnecting")
	sess2, err := mgr.Session(ctx)
	if err != nil {
		result["error"] = "manager reconnect: " + err.Error()
		return result
	}
	if sess2 == sess {
		result["error"] = "manager returned dead session after reconnect"
		return result
	}
	result["reconnected"] = true
	setPhase("reconnected")

	if err := echoOnce(sess2, []byte("after-reconnect")); err != nil {
		result["error"] = "reconnect echo: " + err.Error()
		return result
	}
	result["reconnectEcho"] = true
	setPhase("reconnect_echo_ok")

	if err := waitDirect(ctx, sess2); err != nil {
		result["error"] = "reconnect direct: " + err.Error()
		return result
	}
	result["reconnectDirectActive"] = sess2.DirectActive()
	setPhase("reconnect_direct_connected")

	if err := echoOnce(sess2, []byte("after-reconnect-switch")); err != nil {
		result["error"] = "reconnect post-switch echo: " + err.Error()
		return result
	}
	result["reconnectPostSwitch"] = true
	closed, err = waitRelayClosed(ctx, sess2, 5*time.Second)
	if err != nil {
		result["error"] = "reconnect wait relay close: " + err.Error()
		return result
	}
	result["reconnectRelayClosed"] = closed
	result["reconnectPSKActive"] = sess.HasPSK() && sess2.HasPSK()
	setPhase("done")
	result["ok"] = true
	return result
}

func waitDirect(ctx context.Context, sess *tunnel.Session) error {
	for !sess.DirectActive() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sess.Done():
			return io.ErrClosedPipe
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

func waitRelayClosed(ctx context.Context, sess *tunnel.Session, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for !sess.RelayClosed() {
		if time.Now().After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-sess.Done():
			return sess.RelayClosed(), nil
		case <-time.After(20 * time.Millisecond):
		}
	}
	return true, nil
}

func waitSessionDone(ctx context.Context, sess *tunnel.Session, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-sess.Done():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("session did not close")
	}
}

func echoOnce(sess *tunnel.Session, payload []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sess.OpenStream(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))

	writeDone := make(chan error, 1)
	go func() {
		_, err := stream.Write(payload)
		writeDone <- err
	}()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		return err
	}
	if err := <-writeDone; err != nil {
		return err
	}
	if !bytes.Equal(got, payload) {
		return fmt.Errorf("echo payload mismatch")
	}
	return nil
}
