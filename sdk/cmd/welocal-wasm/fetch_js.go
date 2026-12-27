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

	"remoon.net/we-local/gateway"
	"remoon.net/we-local/sdk"
)

type nodeHandle struct {
	ctx       context.Context
	cancel    context.CancelFunc
	node      *sdk.Node
	gateway   *gateway.Node
	object    js.Value
	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
	exit      chan struct{}
	exitOnce  sync.Once
}

func newNode(cfg js.Value) (*nodeHandle, error) {
	parsed, err := parseConfig(cfg)
	if err != nil {
		return nil, err
	}
	node, err := sdk.NewNode(parsed)
	if err != nil {
		return nil, err
	}
	gw, err := gateway.NewNode(gateway.NodeConfig{
		Domain:     parsed.domain,
		Services:   parsed.services,
		OpenStream: node.OpenStream,
	})
	if err != nil {
		_ = node.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &nodeHandle{
		ctx:       ctx,
		cancel:    cancel,
		node:      node,
		gateway:   gw,
		closeDone: make(chan struct{}),
		exit:      make(chan struct{}),
	}
	if len(parsed.services) > 0 {
		go func() {
			_ = gw.ServeListener(ctx, node.Listen())
		}()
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
		resp, err := h.gateway.Do(req)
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
			_ = h.gateway.Close()
			h.closeErr = h.node.Close()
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
		return nil, errors.New("welocal: fetch requires a URL")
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
			return nil, errors.New("welocal: fetch init must be an object")
		}
		if m := init.Get("method"); !m.IsUndefined() && !m.IsNull() {
			if m.Type() != js.TypeString {
				return nil, errors.New("welocal: fetch method must be a string")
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
		return nil, fmt.Errorf("welocal: invalid URL %q: %w", rawURL, err)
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
	return "", errors.New("welocal: fetch URL must be a string or URL")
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
	return nil, errors.New("welocal: fetch body must be a string, Uint8Array, or ArrayBuffer")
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
		return js.Undefined(), fmt.Errorf("welocal: read response body: %w", err)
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
