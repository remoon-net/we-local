//go:build js && wasm

package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"syscall/js"
	"time"

	"remoon.net/we-local/relay"
	"remoon.net/we-local/sdk"
	"remoon.net/we-local/tunnel"
)

type jsConfig struct {
	domain         string
	profiles       map[string]sdk.Profile
	defaultProfile string
	peers          []sdk.PeerConfig
	device         *sdk.DeviceConfig
}

func (c *jsConfig) Domain() string                    { return c.domain }
func (c *jsConfig) Profiles() map[string]sdk.Profile  { return c.profiles }
func (c *jsConfig) DefaultProfile() string            { return c.defaultProfile }
func (c *jsConfig) Peers() []sdk.PeerConfig           { return c.peers }
func (c *jsConfig) Device() (*sdk.DeviceConfig, bool) { return c.device, c.device != nil }

func parseConfig(cfg js.Value) (*jsConfig, error) {
	if cfg.IsUndefined() || cfg.IsNull() || cfg.Type() != js.TypeObject {
		return nil, errors.New("welocal: create config object is required")
	}
	domain := ""
	if dv := cfg.Get("domain"); !dv.IsUndefined() && !dv.IsNull() {
		if dv.Type() != js.TypeString {
			return nil, errors.New("welocal: domain must be a string")
		}
		domain = dv.String()
	}
	profiles, err := parseProfiles(cfg.Get("profiles"))
	if err != nil {
		return nil, err
	}
	defaultProfile := ""
	if dp := cfg.Get("defaultProfile"); !dp.IsUndefined() && !dp.IsNull() {
		if dp.Type() != js.TypeString {
			return nil, errors.New("welocal: defaultProfile must be a string")
		}
		defaultProfile = dp.String()
	}
	if defaultProfile == "" {
		if _, ok := profiles["default"]; ok {
			defaultProfile = "default"
		} else if len(profiles) == 1 {
			for name := range profiles {
				defaultProfile = name
			}
		}
	}
	if defaultProfile != "" {
		if _, ok := profiles[defaultProfile]; !ok {
			return nil, fmt.Errorf("welocal: defaultProfile %q not found", defaultProfile)
		}
	}
	peers, err := parsePeers(cfg.Get("peers"))
	if err != nil {
		return nil, err
	}
	var device *sdk.DeviceConfig
	if deviceValue := cfg.Get("device"); !deviceValue.IsUndefined() && !deviceValue.IsNull() {
		device, err = parseDeviceConfig(deviceValue)
		if err != nil {
			return nil, err
		}
	}
	if device == nil {
		hasOutbound := false
		for _, peer := range peers {
			if len(peer.WhipURLs) > 0 {
				hasOutbound = true
				break
			}
		}
		if !hasOutbound {
			return nil, errors.New("welocal: create requires device or at least one peer with whipURLs")
		}
	}
	return &jsConfig{domain: domain, profiles: profiles, defaultProfile: defaultProfile, peers: peers, device: device}, nil
}

func parseProfiles(v js.Value) (map[string]sdk.Profile, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("welocal: profiles object is required")
	}
	names := js.Global().Get("Object").Call("keys", v)
	if names.Length() == 0 {
		return nil, errors.New("welocal: profiles object is empty")
	}
	profiles := make(map[string]sdk.Profile, names.Length())
	for i := 0; i < names.Length(); i++ {
		name := names.Index(i).String()
		pv := v.Get(name)
		if pv.IsUndefined() || pv.IsNull() || pv.Type() != js.TypeObject {
			return nil, fmt.Errorf("welocal: profile %q must be an object", name)
		}
		direct, err := parseDirectConfig(pv.Get("direct"))
		if err != nil {
			return nil, fmt.Errorf("welocal: profile %q: %w", name, err)
		}
		transportMode, err := parseTransportMode(pv.Get("transportMode"))
		if err != nil {
			return nil, fmt.Errorf("welocal: profile %q: %w", name, err)
		}
		if direct.Policy != relay.PolicyRelayOnly && !hasWebRTC() {
			return nil, fmt.Errorf(`welocal: profile %q requires WebRTC direct transport, but RTCPeerConnection is unavailable (install wrtc in Node or set direct.policy to "relay_only")`, name)
		}
		profiles[name] = sdk.Profile{Direct: direct, TransportMode: transportMode}
	}
	return profiles, nil
}

func decodeHex(v js.Value, field string) ([]byte, error) {
	if v.IsUndefined() || v.IsNull() {
		return nil, nil
	}
	if v.Type() != js.TypeString {
		return nil, fmt.Errorf("welocal: %s must be a hex string", field)
	}
	b, err := hex.DecodeString(v.String())
	if err != nil {
		return nil, fmt.Errorf("welocal: %s: %w", field, err)
	}
	return b, nil
}

func parseIdentity(v js.Value) (tunnel.Identity, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return tunnel.Identity{}, errors.New("welocal: identity object with private/public hex is required")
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
		return tunnel.Identity{}, errors.New("welocal: identity.private and identity.public are required")
	}
	return tunnel.Identity{Private: priv, Public: pub}, nil
}

func parseDurationMillis(v js.Value, field string, def time.Duration) (time.Duration, error) {
	if v.IsUndefined() || v.IsNull() {
		return def, nil
	}
	if v.Type() != js.TypeNumber {
		return 0, fmt.Errorf("welocal: %s must be a number of milliseconds", field)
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
		return nil, fmt.Errorf("welocal: %s must be an array of strings", plural)
	}
	out := make([]string, 0, v.Length())
	for i := 0; i < v.Length(); i++ {
		item := v.Index(i)
		if item.Type() != js.TypeString {
			return nil, fmt.Errorf("welocal: %s[%d] must be a string", plural, i)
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
		return nil, fmt.Errorf("welocal: %s must be a string", singular)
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
			return cfg, errors.New("welocal: direct must be an object")
		}
		if p := v.Get("policy"); !p.IsUndefined() && !p.IsNull() {
			if p.Type() != js.TypeString {
				return cfg, errors.New("welocal: direct.policy must be a string")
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
				return cfg, errors.New("welocal: direct.includeLoopback must be a boolean")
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
			return 0, errors.New("welocal: transportMode must be non-zero")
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
	return 0, fmt.Errorf("welocal: invalid transportMode %v", v)
}

func parseBackoff(obj js.Value, field string, def time.Duration) (time.Duration, error) {
	return parseDurationMillis(obj.Get(field), field, def)
}

func parsePeers(v js.Value) ([]sdk.PeerConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("welocal: peers object is required")
	}
	names := js.Global().Get("Object").Call("keys", v)
	if names.Length() == 0 {
		return nil, errors.New("welocal: peers object is empty")
	}
	peers := make([]sdk.PeerConfig, 0, names.Length())
	for i := 0; i < names.Length(); i++ {
		name := names.Index(i).String()
		peer, err := parsePeer(name, v.Get(name))
		if err != nil {
			return nil, err
		}
		peers = append(peers, peer)
	}
	return peers, nil
}

func parsePeer(name string, v js.Value) (sdk.PeerConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q config must be an object", name)
	}
	identity, err := parseIdentity(v.Get("identity"))
	if err != nil {
		return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q: %w", name, err)
	}
	peerPublic, err := decodeHex(v.Get("peerPublic"), "peers."+name+".peerPublic")
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	if len(peerPublic) == 0 {
		return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q requires peerPublic", name)
	}
	psk, err := decodeHex(v.Get("psk"), "peers."+name+".psk")
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	if len(psk) > 0 && len(psk) != tunnel.PSKSize {
		return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q psk must be %d bytes", name, tunnel.PSKSize)
	}
	pairingCode := ""
	if pc := v.Get("pairingCode"); !pc.IsUndefined() && !pc.IsNull() {
		if pc.Type() != js.TypeString {
			return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q pairingCode must be a string", name)
		}
		pairingCode = pc.String()
	}
	if len(psk) == 0 && pairingCode == "" {
		return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q requires psk or pairingCode", name)
	}
	ip := ""
	if iv := v.Get("ip"); !iv.IsUndefined() && !iv.IsNull() {
		if iv.Type() != js.TypeString {
			return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q ip must be a string", name)
		}
		ip = iv.String()
	}
	profile := ""
	if pv := v.Get("profile"); !pv.IsUndefined() && !pv.IsNull() {
		if pv.Type() != js.TypeString {
			return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q profile must be a string", name)
		}
		profile = pv.String()
	}
	whipURLs, err := fieldStringList(v, "whipURLs", "whipURL")
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	handshakeTimeout, err := parseDurationMillis(v.Get("handshakeTimeout"), "peers."+name+".handshakeTimeout", 10*time.Second)
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	offerer := true
	if of := v.Get("offerer"); !of.IsUndefined() && !of.IsNull() {
		if of.Type() != js.TypeBoolean {
			return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q offerer must be a boolean", name)
		}
		offerer = of.Bool()
	}
	onDemand := false
	if od := v.Get("onDemand"); !od.IsUndefined() && !od.IsNull() {
		if od.Type() != js.TypeBoolean {
			return sdk.PeerConfig{}, fmt.Errorf("welocal: peer %q onDemand must be a boolean", name)
		}
		onDemand = od.Bool()
	}
	reconnectMin, err := parseDurationMillis(v.Get("reconnectMin"), "peers."+name+".reconnectMin", 0)
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	reconnectMax, err := parseDurationMillis(v.Get("reconnectMax"), "peers."+name+".reconnectMax", 0)
	if err != nil {
		return sdk.PeerConfig{}, err
	}
	return sdk.PeerConfig{
		Name:    name,
		IP:      ip,
		Profile: profile,
		ManagerConfig: relay.ManagerConfig{
			WhipURLs: whipURLs,
			Dial: tunnel.DialConfig{
				Identity:         identity,
				PeerPublic:       peerPublic,
				PSK:              psk,
				PairingCode:      pairingCode,
				HandshakeTimeout: handshakeTimeout,
			},
			Offerer:      offerer,
			OnDemand:     onDemand,
			ReconnectMin: reconnectMin,
			ReconnectMax: reconnectMax,
		},
	}, nil
}

func parseDeviceConfig(v js.Value) (*sdk.DeviceConfig, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("welocal: device config object is required")
	}
	rawLinkURLs, err := fieldStringList(v, "linkURLs", "linkURL")
	if err != nil {
		return nil, err
	}
	if len(rawLinkURLs) == 0 {
		return nil, errors.New("welocal: device.linkURLs is required")
	}
	linkURLs := filterBrowserLinkURLs(rawLinkURLs)
	services, err := parseServices(v.Get("services"))
	if err != nil {
		return nil, err
	}
	handshakeTimeout, err := parseDurationMillis(v.Get("handshakeTimeout"), "device.handshakeTimeout", 10*time.Second)
	if err != nil {
		return nil, err
	}
	backoffMin, err := parseBackoff(v, "backoffMin", 0)
	if err != nil {
		return nil, err
	}
	backoffMax, err := parseBackoff(v, "backoffMax", 0)
	if err != nil {
		return nil, err
	}
	return &sdk.DeviceConfig{
		DeviceConfig: relay.DeviceConfig{
			LinkURLs:   linkURLs,
			BackoffMin: backoffMin,
			BackoffMax: backoffMax,
		},
		HandshakeTimeout: handshakeTimeout,
		Services:         services,
	}, nil
}

func filterBrowserLinkURLs(urls []string) []string {
	kept := make([]string, 0, len(urls))
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err == nil && strings.EqualFold(u.Scheme, "ssh") {
			consoleWarn("welocal: ssh link is not supported in browser/wasm, ignoring " + raw)
			continue
		}
		kept = append(kept, raw)
	}
	return kept
}

func consoleWarn(msg string) {
	console := js.Global().Get("console")
	if console.IsUndefined() || console.IsNull() {
		return
	}
	console.Call("warn", msg)
}

func parseServices(v js.Value) (map[string]http.Handler, error) {
	if v.IsUndefined() || v.IsNull() || v.Type() != js.TypeObject {
		return nil, errors.New("welocal: services object is required")
	}
	names := js.Global().Get("Object").Call("keys", v)
	if names.Length() == 0 {
		return nil, errors.New("welocal: services object is empty")
	}
	services := make(map[string]http.Handler, names.Length())
	for i := 0; i < names.Length(); i++ {
		name := names.Index(i).String()
		svc := v.Get(name)
		switch svc.Type() {
		case js.TypeString:
			h, err := newJSUpstreamHandler(svc.String())
			if err != nil {
				return nil, fmt.Errorf("welocal: service %q: %w", name, err)
			}
			services[name] = h
		case js.TypeFunction:
			services[name] = newJSHandler(svc)
		default:
			return nil, fmt.Errorf("welocal: service %q must be a handler function or upstream URL string", name)
		}
	}
	return services, nil
}
