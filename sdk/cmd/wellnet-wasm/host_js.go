//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"syscall/js"
	"time"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/gateway"
	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

type deviceConfig struct {
	linkURLs   []string
	accept     tunnel.AcceptConfig
	direct     relay.DirectConfig
	backoffMin time.Duration
	backoffMax time.Duration
	services   map[string]http.Handler
}

func (d *deviceConfig) handler(node *gateway.Node) func(context.Context, carrier.Carrier) {
	return func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, d.accept)
		if err != nil {
			return
		}
		defer sess.Close()

		sctx, scancel := context.WithCancel(hctx)
		defer scancel()
		go func() {
			_ = relay.RunDirect(sctx, sess, false, d.direct)
		}()
		_ = node.ServeSession(sctx, sess)
	}
}

type inboundPeer struct {
	public      []byte
	psk         []byte
	pairingCode string
}

func parseDeviceConfig(v js.Value, identity tunnel.Identity, hasIdentity bool, defaultDirect relay.DirectConfig) (*deviceConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("wellnet: device config object is required")
	}
	if !hasIdentity {
		return nil, errors.New("wellnet: device requires node-level identity")
	}
	linkURLs, err := fieldStringList(v, "linkURLs", "linkURL")
	if err != nil {
		return nil, err
	}
	if len(linkURLs) == 0 {
		return nil, errors.New("wellnet: device.linkURLs is required")
	}
	peersObj := v.Get("peers")
	if peersObj.IsUndefined() || peersObj.IsNull() || peersObj.Type() != js.TypeObject {
		return nil, errors.New("wellnet: device.peers object is required")
	}
	names := js.Global().Get("Object").Call("keys", peersObj)
	if names.Length() == 0 {
		return nil, errors.New("wellnet: device.peers object is empty")
	}
	peers := make([]inboundPeer, 0, names.Length())
	for i := 0; i < names.Length(); i++ {
		name := names.Index(i).String()
		pv := peersObj.Get(name)
		if pv.IsUndefined() || pv.IsNull() || pv.Type() != js.TypeObject {
			return nil, fmt.Errorf("wellnet: device.peers.%s must be an object", name)
		}
		public, err := decodeHex(pv.Get("public"), "device.peers."+name+".public")
		if err != nil {
			return nil, err
		}
		if len(public) == 0 {
			return nil, fmt.Errorf("wellnet: device.peers.%s.public is required", name)
		}
		psk, err := decodeHex(pv.Get("psk"), "device.peers."+name+".psk")
		if err != nil {
			return nil, err
		}
		if len(psk) > 0 && len(psk) != tunnel.PSKSize {
			return nil, fmt.Errorf("wellnet: device.peers.%s.psk must be %d bytes", name, tunnel.PSKSize)
		}
		pairingCode := ""
		if pc := pv.Get("pairingCode"); !pc.IsUndefined() && !pc.IsNull() {
			if pc.Type() != js.TypeString {
				return nil, fmt.Errorf("wellnet: device.peers.%s.pairingCode must be a string", name)
			}
			pairingCode = pc.String()
		}
		if len(psk) == 0 && pairingCode == "" {
			return nil, fmt.Errorf("wellnet: device.peers.%s requires psk or pairingCode", name)
		}
		peers = append(peers, inboundPeer{public: public, psk: psk, pairingCode: pairingCode})
	}
	services, err := parseServices(v.Get("services"))
	if err != nil {
		return nil, err
	}
	transportMode, err := parseTransportMode(v.Get("transportMode"))
	if err != nil {
		return nil, err
	}
	handshakeTimeout, err := parseDurationMillis(v.Get("handshakeTimeout"), "device.handshakeTimeout", 10*time.Second)
	if err != nil {
		return nil, err
	}
	direct := defaultDirect
	if dv := v.Get("direct"); !dv.IsUndefined() && !dv.IsNull() {
		direct, err = parseDirectConfig(dv)
		if err != nil {
			return nil, err
		}
	}
	backoffMin, err := parseBackoff(v, "backoffMin", 0)
	if err != nil {
		return nil, err
	}
	backoffMax, err := parseBackoff(v, "backoffMax", 0)
	if err != nil {
		return nil, err
	}

	keyTag := tunnel.KeyTag(identity.Public)
	verify := func(peerStatic []byte, pairingCode string) ([]byte, error) {
		for _, peer := range peers {
			if !bytes.Equal(peer.public, peerStatic) {
				continue
			}
			if len(peer.psk) > 0 {
				return append([]byte(nil), peer.psk...), nil
			}
			if len(peer.pairingCode) > 0 && subtle.ConstantTimeCompare([]byte(peer.pairingCode), []byte(pairingCode)) == 1 {
				return nil, nil
			}
			return nil, tunnel.ErrPairing
		}
		return nil, tunnel.ErrPairing
	}
	resolve := func(tag [8]byte) (tunnel.AcceptTarget, bool) {
		if tag != keyTag {
			return tunnel.AcceptTarget{}, false
		}
		return tunnel.AcceptTarget{
			Identity:      identity,
			TransportMode: transportMode,
			Verify:        verify,
		}, true
	}
	acceptCfg := tunnel.AcceptConfig{
		Identity:         identity,
		TransportMode:    transportMode,
		HandshakeTimeout: handshakeTimeout,
		Resolve:          resolve,
	}
	return &deviceConfig{
		linkURLs:   linkURLs,
		accept:     acceptCfg,
		direct:     direct,
		backoffMin: backoffMin,
		backoffMax: backoffMax,
		services:   services,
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
