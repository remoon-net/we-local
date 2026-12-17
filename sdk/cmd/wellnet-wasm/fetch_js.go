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

	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

type nodeHandle struct {
	ctx         context.Context
	cancel      context.CancelFunc
	node        *gateway.Node
	managers    []*relay.Manager
	deviceErrCh <-chan error
	object      js.Value
	closeOnce   sync.Once
	closeDone   chan struct{}
	closeErr    error
	exit        chan struct{}
	exitOnce    sync.Once
}

func newNode(cfg js.Value) (*nodeHandle, error) {
	if cfg.IsUndefined() || cfg.IsNull() || cfg.Type() != js.TypeObject {
		return nil, errors.New("wellnet: create config object is required")
	}
	domain := ""
	if v := cfg.Get("domain"); !v.IsUndefined() && !v.IsNull() {
		if v.Type() != js.TypeString {
			return nil, errors.New("wellnet: domain must be a string")
		}
		domain = v.String()
	}
	defaultDirect, err := parseDirectConfig(cfg.Get("direct"))
	if err != nil {
		return nil, err
	}
	peers, err := parsePeers(cfg.Get("peers"), defaultDirect)
	if err != nil {
		return nil, err
	}
	var device *deviceConfig
	if deviceValue := cfg.Get("device"); !deviceValue.IsUndefined() && !deviceValue.IsNull() {
		device, err = parseDeviceConfig(deviceValue, defaultDirect)
		if err != nil {
			return nil, err
		}
	}

	var outbound []peerConfig
	for _, peer := range peers {
		if len(peer.whipURLs) > 0 {
			outbound = append(outbound, peer)
		}
	}
	if device == nil && len(outbound) == 0 {
		return nil, errors.New("wellnet: create requires device or at least one peer with whipURLs")
	}

	managers := make([]*relay.Manager, 0, len(outbound))
	sources := make(map[string]gateway.SessionSource, len(outbound))
	for _, peer := range outbound {
		mgr, err := relay.NewManager(peer.managerConfig())
		if err != nil {
			for _, m := range managers {
				_ = m.Close()
			}
			return nil, fmt.Errorf("wellnet: peer %q: %w", peer.name, err)
		}
		managers = append(managers, mgr)
		sources[peer.name] = mgr
	}
	var services map[string]http.Handler
	var acceptCfg tunnel.AcceptConfig
	if device != nil {
		services = device.services
		acceptCfg, err = device.acceptConfig(peers)
		if err != nil {
			for _, m := range managers {
				_ = m.Close()
			}
			return nil, err
		}
	}
	node, err := gateway.NewNode(gateway.NodeConfig{
		Domain:   domain,
		Friends:  sources,
		Services: services,
	})
	if err != nil {
		for _, m := range managers {
			_ = m.Close()
		}
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())

	var deviceErrCh <-chan error
	if device != nil {
		devCfg := relay.DeviceConfig{
			LinkURLs:   device.linkURLs,
			Handler:    device.handler(node, acceptCfg),
			BackoffMin: device.backoffMin,
			BackoffMax: device.backoffMax,
		}
		errCh := make(chan error, 1)
		deviceErrCh = errCh
		go func() {
			errCh <- relay.ServeDevice(ctx, devCfg)
		}()
	}
	for _, mgr := range managers {
		go func(m *relay.Manager) {
			_ = m.Run(ctx)
		}(mgr)
	}

	h := &nodeHandle{
		ctx:         ctx,
		cancel:      cancel,
		node:        node,
		managers:    managers,
		deviceErrCh: deviceErrCh,
		closeDone:   make(chan struct{}),
		exit:        make(chan struct{}),
	}
	obj := js.Global().Get("Object").New()
	obj.Set("fetch", js.FuncOf(h.fetch))
	obj.Set("close", js.FuncOf(h.close))
	h.object = obj
	return h, nil
}

func (h *nodeHandle) fetch(this js.Value, args []js.Value) any {
	return promise(func() (js.Value, error) {
		req, err := buildHTTPRequest(h.ctx, args)
		if err != nil {
			return js.Undefined(), err
		}
		resp, err := h.node.Do(req)
		if err != nil {
			return js.Undefined(), err
		}
		defer resp.Body.Close()
		return jsResponse(resp)
	})
}

func (h *nodeHandle) close(this js.Value, args []js.Value) any {
	p, resolve, reject := newPromise()
	h.closeOnce.Do(func() {
		go func() {
			h.cancel()
			for _, m := range h.managers {
				_ = m.Close()
			}
			_ = h.node.Close()
			if h.deviceErrCh != nil {
				err := <-h.deviceErrCh
				if err != nil && !errors.Is(err, context.Canceled) {
					h.closeErr = err
				}
			}
			close(h.closeDone)
		}()
	})
	go func() {
		<-h.closeDone
		if h.closeErr != nil {
			reject.Invoke(jsError(h.closeErr))
		} else {
			resolve.Invoke(js.Undefined())
		}
		h.exitOnce.Do(func() { close(h.exit) })
	}()
	return p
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
