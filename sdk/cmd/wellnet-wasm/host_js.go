//go:build js && wasm

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall/js"
	"time"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

func listen(this js.Value, args []js.Value) any {
	return promise(func() (js.Value, error) {
		if len(args) == 0 || args[0].IsUndefined() || args[0].IsNull() || args[0].Type() != js.TypeObject {
			return js.Undefined(), errors.New("wellnet: listen config object is required")
		}
		cfg := args[0]
		domain := ""
		if v := cfg.Get("domain"); !v.IsUndefined() && !v.IsNull() {
			if v.Type() != js.TypeString {
				return js.Undefined(), errors.New("wellnet: domain must be a string")
			}
			domain = v.String()
		}
		linkURLs, err := fieldStringList(cfg, "linkURLs", "linkURL")
		if err != nil {
			return js.Undefined(), err
		}
		if len(linkURLs) == 0 {
			return js.Undefined(), errors.New("wellnet: linkURLs is required")
		}
		acceptCfg, err := parseAcceptConfig(cfg.Get("accept"))
		if err != nil {
			return js.Undefined(), err
		}
		directCfg, err := parseDirectConfig(cfg.Get("direct"))
		if err != nil {
			return js.Undefined(), err
		}
		backoffMin, err := parseBackoff(cfg, "backoffMin", 0)
		if err != nil {
			return js.Undefined(), err
		}
		backoffMax, err := parseBackoff(cfg, "backoffMax", 0)
		if err != nil {
			return js.Undefined(), err
		}
		services, err := parseServices(cfg.Get("services"))
		if err != nil {
			return js.Undefined(), err
		}
		host, err := gateway.NewHost(gateway.HostConfig{
			Domain:   domain,
			Services: services,
		})
		if err != nil {
			return js.Undefined(), err
		}

		ctx, cancel := context.WithCancel(context.Background())
		handler := func(hctx context.Context, c carrier.Carrier) {
			sess, err := tunnel.Accept(hctx, c, acceptCfg)
			if err != nil {
				return
			}
			defer sess.Close()

			sctx, scancel := context.WithCancel(hctx)
			defer scancel()
			go func() {
				_ = relay.RunDirect(sctx, sess, false, directCfg)
			}()
			_ = host.ServeSession(sctx, sess)
		}
		devCfg := relay.DeviceConfig{
			LinkURLs:   linkURLs,
			Handler:    handler,
			BackoffMin: backoffMin,
			BackoffMax: backoffMax,
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- relay.ServeDevice(ctx, devCfg)
		}()

		h := &listenHandle{cancel: cancel, errCh: errCh, done: make(chan struct{})}
		obj := js.Global().Get("Object").New()
		obj.Set("close", js.FuncOf(h.close))
		return obj, nil
	})
}

func parseAcceptConfig(v js.Value) (tunnel.AcceptConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return tunnel.AcceptConfig{}, errors.New("wellnet: accept config object is required")
	}
	identity, err := parseIdentity(v.Get("identity"))
	if err != nil {
		return tunnel.AcceptConfig{}, err
	}
	peerPublic, err := decodeHex(v.Get("peerPublic"), "accept.peerPublic")
	if err != nil {
		return tunnel.AcceptConfig{}, err
	}
	if len(peerPublic) == 0 {
		return tunnel.AcceptConfig{}, errors.New("wellnet: accept.peerPublic is required")
	}
	psk, err := decodeHex(v.Get("psk"), "accept.psk")
	if err != nil {
		return tunnel.AcceptConfig{}, err
	}
	pairingCode := ""
	if pc := v.Get("pairingCode"); !pc.IsUndefined() && !pc.IsNull() {
		if pc.Type() != js.TypeString {
			return tunnel.AcceptConfig{}, errors.New("wellnet: accept.pairingCode must be a string")
		}
		pairingCode = pc.String()
	}
	transportMode, err := parseTransportMode(v.Get("transportMode"))
	if err != nil {
		return tunnel.AcceptConfig{}, err
	}
	handshakeTimeout, err := parseDurationMillis(v.Get("handshakeTimeout"), "accept.handshakeTimeout", 10*time.Second)
	if err != nil {
		return tunnel.AcceptConfig{}, err
	}
	return tunnel.AcceptConfig{
		Identity:         identity,
		PeerPublic:       peerPublic,
		PSK:              psk,
		PairingCode:      pairingCode,
		TransportMode:    transportMode,
		HandshakeTimeout: handshakeTimeout,
	}, nil
}

func parseServices(v js.Value) (map[string]http.Handler, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("wellnet: services object is required")
	}
	names := js.Global().Get("Object").Call("keys", v)
	if names.Length() == 0 {
		return nil, errors.New("wellnet: services object is empty")
	}
	services := make(map[string]http.Handler, names.Length())
	for i := 0; i < names.Length(); i++ {
		name := names.Index(i).String()
		svc := v.Get(name)
		switch svc.Type() {
		case js.TypeString:
			h, err := newJSUpstreamHandler(svc.String())
			if err != nil {
				return nil, fmt.Errorf("wellnet: service %q: %w", name, err)
			}
			services[name] = h
		case js.TypeFunction:
			services[name] = newJSHandler(svc)
		default:
			return nil, fmt.Errorf("wellnet: service %q must be a handler function or upstream URL string", name)
		}
	}
	return services, nil
}

type listenHandle struct {
	cancel   context.CancelFunc
	errCh    <-chan error
	once     sync.Once
	done     chan struct{}
	closeErr error
}

func (h *listenHandle) close(this js.Value, args []js.Value) any {
	h.once.Do(func() {
		go func() {
			h.cancel()
			h.closeErr = <-h.errCh
			close(h.done)
		}()
	})
	return promise(func() (js.Value, error) {
		<-h.done
		if h.closeErr != nil && !errors.Is(h.closeErr, context.Canceled) {
			return js.Undefined(), h.closeErr
		}
		return js.Undefined(), nil
	})
}

type handlerResult struct {
	status  int
	headers http.Header
	body    []byte
}

func newJSHandler(fn js.Value) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, err := invokeJSHandler(fn, r)
		if err != nil {
			http.Error(w, "wellnet: js handler: "+err.Error(), http.StatusBadGateway)
			return
		}
		writeHandlerResult(w, res)
	})
}

func newJSUpstreamHandler(target string) (http.Handler, error) {
	if !strings.Contains(target, "://") {
		target = "http://" + target
	}
	base, err := url.Parse(target)
	if err != nil || base.Host == "" {
		return nil, fmt.Errorf("invalid upstream URL %q", target)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetURL := joinUpstreamURL(base, r.URL)
		req, err := jsRequestForURL(targetURL, r)
		if err != nil {
			http.Error(w, "wellnet: upstream request: "+err.Error(), http.StatusBadGateway)
			return
		}
		res, err := awaitJSResponse(js.Global().Call("fetch", req))
		if err != nil {
			http.Error(w, "wellnet: upstream fetch: "+err.Error(), http.StatusBadGateway)
			return
		}
		writeHandlerResult(w, res)
	}), nil
}

func joinUpstreamURL(base *url.URL, reqURL *url.URL) string {
	u := *base
	basePath := strings.TrimRight(u.Path, "/")
	reqPath := "/" + strings.TrimLeft(reqURL.Path, "/")
	if basePath != "" {
		u.Path = basePath + reqPath
	} else {
		u.Path = reqPath
	}
	u.RawQuery = reqURL.RawQuery
	return u.String()
}

func writeHandlerResult(w http.ResponseWriter, res handlerResult) {
	for k, values := range res.headers {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	status := res.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if status != http.StatusNoContent && status != http.StatusNotModified {
		_, _ = w.Write(res.body)
	}
}

func invokeJSHandler(fn js.Value, httpReq *http.Request) (handlerResult, error) {
	var reqValue js.Value
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("%v", r)
			}
		}()
		reqValue, err = jsRequestForURL(logicalRequestURL(httpReq), httpReq)
		if err == nil {
			reqValue = fn.Invoke(reqValue)
		}
	}()
	if err != nil {
		return handlerResult{}, err
	}
	return awaitJSResponse(reqValue)
}

func logicalRequestURL(r *http.Request) string {
	host := r.Host
	if host == "" {
		host = "localhost"
	}
	return "http://" + host + r.URL.RequestURI()
}

func jsRequestForURL(rawURL string, r *http.Request) (js.Value, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return js.Undefined(), fmt.Errorf("read request body: %w", err)
	}
	headers := js.Global().Get("Headers").New()
	for k, values := range r.Header {
		for _, v := range values {
			headers.Call("append", k, v)
		}
	}
	init := js.Global().Get("Object").New()
	init.Set("method", r.Method)
	init.Set("headers", headers)
	if len(body) > 0 {
		arr := js.Global().Get("Uint8Array").New(len(body))
		js.CopyBytesToJS(arr, body)
		init.Set("body", arr)
	}
	return js.Global().Get("Request").New(rawURL, init), nil
}

type jsResponseOutcome struct {
	res handlerResult
	err error
}

func awaitJSResponse(value js.Value) (result handlerResult, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	ch := make(chan jsResponseOutcome, 1)
	var callbacks []js.Func
	defer func() {
		for _, cb := range callbacks {
			cb.Release()
		}
	}()

	onResp := js.FuncOf(func(this js.Value, args []js.Value) any {
		resp := args[0]
		if resp.IsUndefined() || resp.IsNull() {
			ch <- jsResponseOutcome{err: errors.New("js fetch returned no response")}
			return nil
		}
		headers := make(http.Header)
		if h := resp.Get("headers"); !h.IsUndefined() && !h.IsNull() {
			var hcb js.Func
			hcb = js.FuncOf(func(this js.Value, a []js.Value) any {
				headers.Add(a[1].String(), a[0].String())
				return nil
			})
			h.Call("forEach", hcb)
			hcb.Release()
		}
		status := resp.Get("status").Int()
		bodyPromise := resp.Call("arrayBuffer")

		onBody := js.FuncOf(func(this js.Value, a []js.Value) any {
			body, berr := jsBytes(a[0])
			if berr != nil {
				ch <- jsResponseOutcome{err: berr}
				return nil
			}
			ch <- jsResponseOutcome{res: handlerResult{status: status, headers: headers, body: body}}
			return nil
		})
		onBodyErr := js.FuncOf(func(this js.Value, a []js.Value) any {
			ch <- jsResponseOutcome{err: jsErrorToErr(a[0])}
			return nil
		})
		callbacks = append(callbacks, onBody, onBodyErr)
		bodyPromise.Call("then", onBody, onBodyErr)
		return nil
	})
	onRejected := js.FuncOf(func(this js.Value, args []js.Value) any {
		ch <- jsResponseOutcome{err: jsErrorToErr(args[0])}
		return nil
	})
	callbacks = append(callbacks, onResp, onRejected)
	js.Global().Get("Promise").Call("resolve", value).Call("then", onResp, onRejected)

	out := <-ch
	return out.res, out.err
}
