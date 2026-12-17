//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall/js"
	"time"

	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

type netHandle struct {
	ctx      context.Context
	cancel   context.CancelFunc
	client   *gateway.Client
	managers []*relay.Manager
	closeFn  sync.Once
}

func connect(this js.Value, args []js.Value) any {
	return promise(func() (js.Value, error) {
		if len(args) == 0 || args[0].IsUndefined() || args[0].IsNull() || args[0].Type() != js.TypeObject {
			return js.Undefined(), errors.New("wellnet: connect config object is required")
		}
		cfg := args[0]
		domain := ""
		if v := cfg.Get("domain"); !v.IsUndefined() && !v.IsNull() {
			if v.Type() != js.TypeString {
				return js.Undefined(), errors.New("wellnet: domain must be a string")
			}
			domain = v.String()
		}
		friendsObj := cfg.Get("friends")
		if friendsObj.IsUndefined() || friendsObj.IsNull() || friendsObj.Type() != js.TypeObject {
			return js.Undefined(), errors.New("wellnet: friends object is required")
		}
		names := js.Global().Get("Object").Call("keys", friendsObj)
		if names.Length() == 0 {
			return js.Undefined(), errors.New("wellnet: friends object is empty")
		}

		ctx, cancel := context.WithCancel(context.Background())
		managers := make([]*relay.Manager, 0, names.Length())
		sources := make(map[string]gateway.SessionSource, names.Length())
		cleanup := func() {
			cancel()
			for _, m := range managers {
				_ = m.Close()
			}
		}
		for i := 0; i < names.Length(); i++ {
			name := names.Index(i).String()
			mcfg, err := parseFriendConfig(name, friendsObj.Get(name))
			if err != nil {
				cleanup()
				return js.Undefined(), err
			}
			mgr, err := relay.NewManager(mcfg)
			if err != nil {
				cleanup()
				return js.Undefined(), fmt.Errorf("wellnet: friend %q: %w", name, err)
			}
			managers = append(managers, mgr)
			sources[name] = mgr
			go func(m *relay.Manager) {
				_ = m.Run(ctx)
			}(mgr)
		}
		client, err := gateway.NewClient(gateway.ClientConfig{Domain: domain, Friends: sources})
		if err != nil {
			cleanup()
			return js.Undefined(), err
		}
		h := &netHandle{ctx: ctx, cancel: cancel, client: client, managers: managers}

		obj := js.Global().Get("Object").New()
		obj.Set("fetch", js.FuncOf(h.fetch))
		obj.Set("close", js.FuncOf(h.close))
		return obj, nil
	})
}

func parseFriendConfig(name string, v js.Value) (relay.ManagerConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return relay.ManagerConfig{}, fmt.Errorf("wellnet: friend %q config must be an object", name)
	}
	whipURLs, err := fieldStringList(v, "whipURLs", "whipURL")
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	if len(whipURLs) == 0 {
		return relay.ManagerConfig{}, fmt.Errorf("wellnet: friend %q requires whipURLs", name)
	}
	identity, err := parseIdentity(v.Get("identity"))
	if err != nil {
		return relay.ManagerConfig{}, fmt.Errorf("wellnet: friend %q: %w", name, err)
	}
	peerPublic, err := decodeHex(v.Get("peerPublic"), "peerPublic")
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	if len(peerPublic) == 0 {
		return relay.ManagerConfig{}, fmt.Errorf("wellnet: friend %q requires peerPublic", name)
	}
	psk, err := decodeHex(v.Get("psk"), "psk")
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	pairingCode := ""
	if pc := v.Get("pairingCode"); !pc.IsUndefined() && !pc.IsNull() {
		if pc.Type() != js.TypeString {
			return relay.ManagerConfig{}, errors.New("wellnet: pairingCode must be a string")
		}
		pairingCode = pc.String()
	}
	handshakeTimeout, err := parseDurationMillis(v.Get("handshakeTimeout"), "handshakeTimeout", 10*time.Second)
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	direct, err := parseDirectConfig(v.Get("direct"))
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	offerer := true
	if of := v.Get("offerer"); !of.IsUndefined() && !of.IsNull() {
		if of.Type() != js.TypeBoolean {
			return relay.ManagerConfig{}, errors.New("wellnet: offerer must be a boolean")
		}
		offerer = of.Bool()
	}
	reconnectMin, err := parseDurationMillis(v.Get("reconnectMin"), "reconnectMin", 0)
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	reconnectMax, err := parseDurationMillis(v.Get("reconnectMax"), "reconnectMax", 0)
	if err != nil {
		return relay.ManagerConfig{}, err
	}
	return relay.ManagerConfig{
		WhipURLs: whipURLs,
		Dial: tunnel.DialConfig{
			Identity:         identity,
			PeerPublic:       peerPublic,
			PSK:              psk,
			PairingCode:      pairingCode,
			HandshakeTimeout: handshakeTimeout,
		},
		Direct:       direct,
		Offerer:      offerer,
		ReconnectMin: reconnectMin,
		ReconnectMax: reconnectMax,
	}, nil
}

func (h *netHandle) fetch(this js.Value, args []js.Value) any {
	return promise(func() (js.Value, error) {
		req, err := buildHTTPRequest(h.ctx, args)
		if err != nil {
			return js.Undefined(), err
		}
		resp, err := h.client.Do(req)
		if err != nil {
			return js.Undefined(), err
		}
		defer resp.Body.Close()
		return jsResponse(resp)
	})
}

func (h *netHandle) close(this js.Value, args []js.Value) any {
	h.closeFn.Do(func() {
		h.cancel()
		for _, m := range h.managers {
			_ = m.Close()
		}
		_ = h.client.Close()
	})
	return js.Undefined()
}

func buildHTTPRequest(ctx context.Context, args []js.Value) (*http.Request, error) {
	if len(args) == 0 || args[0].IsUndefined() || args[0].IsNull() {
		return nil, errors.New("wellnet: fetch requires a URL")
	}
	rawURL, err := jsURLString(args[0])
	if err != nil {
		return nil, err
	}
	method := http.MethodGet
	var init js.Value
	if len(args) > 1 {
		init = args[1]
	}
	var header http.Header
	var body []byte
	if !init.IsUndefined() && !init.IsNull() {
		if init.Type() != js.TypeObject {
			return nil, errors.New("wellnet: fetch init must be an object")
		}
		if m := init.Get("method"); !m.IsUndefined() && !m.IsNull() {
			if m.Type() != js.TypeString {
				return nil, errors.New("wellnet: fetch method must be a string")
			}
			method = strings.ToUpper(m.String())
		}
		header, err = jsHeaders(init.Get("headers"))
		if err != nil {
			return nil, err
		}
		body, err = jsBytes(init.Get("body"))
		if err != nil {
			return nil, err
		}
	}
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("wellnet: invalid URL %q: %w", rawURL, err)
	}
	for k, values := range header {
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	return req, nil
}

func jsURLString(v js.Value) (string, error) {
	switch v.Type() {
	case js.TypeString:
		return v.String(), nil
	case js.TypeObject:
		if href := v.Get("href"); !href.IsUndefined() && href.Type() == js.TypeString {
			return href.String(), nil
		}
		if u := v.Get("url"); !u.IsUndefined() && u.Type() == js.TypeString {
			return u.String(), nil
		}
		if ts := v.Get("toString"); !ts.IsUndefined() && ts.Type() == js.TypeFunction {
			return v.Call("toString").String(), nil
		}
	}
	return "", errors.New("wellnet: fetch URL must be a string or URL")
}

func jsHeaders(v js.Value) (http.Header, error) {
	h := make(http.Header)
	if v.IsUndefined() || v.IsNull() {
		return h, nil
	}
	headers := js.Global().Get("Headers").New(v)
	var cb js.Func
	cb = js.FuncOf(func(this js.Value, args []js.Value) any {
		// Headers.forEach callback receives (value, name).
		h.Add(args[1].String(), args[0].String())
		return nil
	})
	headers.Call("forEach", cb)
	cb.Release()
	return h, nil
}

func jsBytes(v js.Value) ([]byte, error) {
	if v.IsUndefined() || v.IsNull() {
		return nil, nil
	}
	if v.Type() == js.TypeString {
		return []byte(v.String()), nil
	}
	u8 := js.Global().Get("Uint8Array")
	if v.InstanceOf(u8) {
		return copyJSBytes(v), nil
	}
	if v.InstanceOf(js.Global().Get("ArrayBuffer")) {
		return copyJSBytes(u8.New(v)), nil
	}
	if v.Type() == js.TypeObject {
		if buf := v.Get("buffer"); !buf.IsUndefined() && !buf.IsNull() && buf.InstanceOf(js.Global().Get("ArrayBuffer")) {
			view := u8.New(buf, v.Get("byteOffset"), v.Get("byteLength"))
			return copyJSBytes(view), nil
		}
		if v.InstanceOf(js.Global().Get("URLSearchParams")) {
			return []byte(v.Call("toString").String()), nil
		}
	}
	return nil, errors.New("wellnet: fetch body must be a string, Uint8Array, or ArrayBuffer")
}

func copyJSBytes(v js.Value) []byte {
	n := v.Get("byteLength").Int()
	out := make([]byte, n)
	js.CopyBytesToGo(out, v)
	return out
}

func jsResponse(resp *http.Response) (js.Value, error) {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return js.Undefined(), fmt.Errorf("wellnet: read response body: %w", err)
	}
	headers := js.Global().Get("Headers").New()
	for k, values := range resp.Header {
		for _, value := range values {
			headers.Call("append", k, value)
		}
	}
	statusText := strings.TrimSpace(strings.TrimPrefix(resp.Status, strconv.Itoa(resp.StatusCode)))
	init := js.Global().Get("Object").New()
	init.Set("status", resp.StatusCode)
	init.Set("statusText", statusText)
	init.Set("headers", headers)

	var bodyValue js.Value
	switch resp.StatusCode {
	case http.StatusNoContent, http.StatusResetContent, http.StatusNotModified:
		bodyValue = js.Null()
	default:
		arr := js.Global().Get("Uint8Array").New(len(body))
		if len(body) > 0 {
			js.CopyBytesToJS(arr, body)
		}
		bodyValue = arr
	}
	return js.Global().Get("Response").New(bodyValue, init), nil
}
