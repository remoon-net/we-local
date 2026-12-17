//go:build js && wasm

package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"syscall/js"
	"time"

	"remoon.net/well-net/relay"
	"remoon.net/well-net/tunnel"
)

func promise(fn func() (js.Value, error)) js.Value {
	var executor js.Func
	executor = js.FuncOf(func(this js.Value, args []js.Value) any {
		resolve, reject := args[0], args[1]
		go func() {
			defer func() {
				if r := recover(); r != nil {
					reject.Invoke(jsError(fmt.Errorf("wellnet: panic: %v", r)))
				}
			}()
			v, err := fn()
			if err != nil {
				reject.Invoke(jsError(err))
				return
			}
			resolve.Invoke(v)
		}()
		return nil
	})
	p := js.Global().Get("Promise").New(executor)
	executor.Release()
	return p
}

func jsError(err error) js.Value {
	return js.Global().Get("Error").New(err.Error())
}

func jsErrorToErr(v js.Value) error {
	if v.IsUndefined() || v.IsNull() {
		return errors.New("wellnet: js error")
	}
	if msg := v.Get("message"); !msg.IsUndefined() && msg.Type() == js.TypeString {
		return errors.New(msg.String())
	}
	return errors.New(v.String())
}

func decodeHex(v js.Value, field string) ([]byte, error) {
	if v.IsUndefined() || v.IsNull() {
		return nil, nil
	}
	if v.Type() != js.TypeString {
		return nil, fmt.Errorf("wellnet: %s must be a hex string", field)
	}
	b, err := hex.DecodeString(v.String())
	if err != nil {
		return nil, fmt.Errorf("wellnet: %s: %w", field, err)
	}
	return b, nil
}

func parseIdentity(v js.Value) (tunnel.Identity, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return tunnel.Identity{}, errors.New("wellnet: identity object with private/public hex is required")
	}
	priv, err := decodeHex(v.Get("private"), "identity.private")
	if err != nil {
		return tunnel.Identity{}, err
	}
	pub, err := decodeHex(v.Get("public"), "identity.public")
	if err != nil {
		return tunnel.Identity{}, err
	}
	if len(priv) == 0 || len(pub) == 0 {
		return tunnel.Identity{}, errors.New("wellnet: identity.private and identity.public are required")
	}
	return tunnel.Identity{Private: priv, Public: pub}, nil
}

func parseDurationMillis(v js.Value, field string, def time.Duration) (time.Duration, error) {
	if v.IsUndefined() || v.IsNull() {
		return def, nil
	}
	if v.Type() != js.TypeNumber {
		return 0, fmt.Errorf("wellnet: %s must be a number of milliseconds", field)
	}
	return time.Duration(v.Float() * float64(time.Millisecond)), nil
}

func parseStringList(v js.Value, plural string) ([]string, error) {
	if v.IsUndefined() || v.IsNull() {
		return nil, nil
	}
	if v.Type() == js.TypeString {
		return []string{v.String()}, nil
	}
	if !js.Global().Get("Array").Call("isArray", v).Bool() {
		return nil, fmt.Errorf("wellnet: %s must be an array of strings", plural)
	}
	out := make([]string, 0, v.Length())
	for i := 0; i < v.Length(); i++ {
		item := v.Index(i)
		if item.Type() != js.TypeString {
			return nil, fmt.Errorf("wellnet: %s[%d] must be a string", plural, i)
		}
		out = append(out, item.String())
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func fieldStringList(obj js.Value, plural, singular string) ([]string, error) {
	list, err := parseStringList(obj.Get(plural), plural)
	if err != nil {
		return nil, err
	}
	if len(list) > 0 {
		return list, nil
	}
	sv := obj.Get(singular)
	if sv.IsUndefined() || sv.IsNull() {
		return nil, nil
	}
	if sv.Type() != js.TypeString {
		return nil, fmt.Errorf("wellnet: %s must be a string", singular)
	}
	if sv.String() == "" {
		return nil, nil
	}
	return []string{sv.String()}, nil
}

func hasWebRTC() bool {
	rc := js.Global().Get("RTCPeerConnection")
	return !rc.IsUndefined() && !rc.IsNull()
}

func parseDirectConfig(v js.Value) (relay.DirectConfig, error) {
	var cfg relay.DirectConfig
	if !v.IsUndefined() && !v.IsNull() {
		if v.Type() != js.TypeObject {
			return cfg, errors.New("wellnet: direct must be an object")
		}
		if p := v.Get("policy"); !p.IsUndefined() && !p.IsNull() {
			if p.Type() != js.TypeString {
				return cfg, errors.New("wellnet: direct.policy must be a string")
			}
			cfg.Policy = relay.Policy(p.String())
		}
		var err error
		if cfg.Timeout, err = parseDurationMillis(v.Get("timeout"), "direct.timeout", 0); err != nil {
			return cfg, err
		}
		if cfg.RetryMin, err = parseDurationMillis(v.Get("retryMin"), "direct.retryMin", 0); err != nil {
			return cfg, err
		}
		if cfg.RetryMax, err = parseDurationMillis(v.Get("retryMax"), "direct.retryMax", 0); err != nil {
			return cfg, err
		}
		if include := v.Get("includeLoopback"); !include.IsUndefined() && !include.IsNull() {
			if include.Type() != js.TypeBoolean {
				return cfg, errors.New("wellnet: direct.includeLoopback must be a boolean")
			}
			cfg.IncludeLoopback = include.Bool()
		}
		if stun := v.Get("stun"); !stun.IsUndefined() && !stun.IsNull() {
			list, err := parseStringList(stun, "direct.stun")
			if err != nil {
				return cfg, err
			}
			cfg.STUN = list
		}
	}
	if cfg.Policy == "" && !hasWebRTC() {
		cfg.Policy = relay.PolicyRelayOnly
	}
	return cfg, nil
}

func parseTransportMode(v js.Value) (uint8, error) {
	if v.IsUndefined() || v.IsNull() {
		return tunnel.TransportRelay | tunnel.TransportDirect, nil
	}
	switch v.Type() {
	case js.TypeNumber:
		mode := uint8(v.Int())
		if mode == 0 {
			return 0, errors.New("wellnet: transportMode must be non-zero")
		}
		return mode, nil
	case js.TypeString:
		switch v.String() {
		case "relay":
			return tunnel.TransportRelay, nil
		case "direct":
			return tunnel.TransportDirect, nil
		case "relay+direct", "both", "auto":
			return tunnel.TransportRelay | tunnel.TransportDirect, nil
		}
	}
	return 0, fmt.Errorf("wellnet: invalid transportMode %v", v)
}

func parseBackoff(obj js.Value, field string, def time.Duration) (time.Duration, error) {
	return parseDurationMillis(obj.Get(field), field, def)
}
