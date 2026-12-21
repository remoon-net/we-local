// Package sdk builds and runs a we-local node from a pluggable Config.
package sdk

import (
	"fmt"
	"net"
	"net/http"
	"time"

	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

// DefaultPeerIP is used when PeerConfig.IP is empty.
const DefaultPeerIP = "127.0.0.2"

// MaxPingInterval is the maximum allowed PeerConfig.PingInterval.
const MaxPingInterval = 120 * time.Second

// PeerConfig configures one friend relationship. TransportMode overrides the
// device transport mode when non-zero. IP is the source address exposed to
// inbound HTTP handlers for requests from this peer (default DefaultPeerIP).
// Pairing enables first-pairing inbound handshakes: PeerPublic may be empty and
// PairingCode is required; after a successful handshake the peer's static key
// is written back to PeerPublic and OnPaired is notified.
type PeerConfig struct {
	Name    string
	IP      string
	Pairing bool
	// PingInterval triggers an on-demand connection and sends a tunnel-level
	// ping to keep an active session alive. Zero disables the periodic ping.
	PingInterval time.Duration
	relay.ManagerConfig
	TransportMode uint8
}

func normalizePeerConfig(peer PeerConfig) (PeerConfig, error) {
	if peer.IP == "" {
		peer.IP = DefaultPeerIP
	}
	if net.ParseIP(peer.IP) == nil {
		return PeerConfig{}, fmt.Errorf("welocal: peer %q invalid ip %q", peer.Name, peer.IP)
	}
	if peer.Pairing && peer.Dial.PairingCode == "" {
		return PeerConfig{}, fmt.Errorf("welocal: pairing peer %q requires pairing code", peer.Name)
	}
	if peer.PingInterval < 0 || peer.PingInterval > MaxPingInterval {
		return PeerConfig{}, fmt.Errorf("welocal: peer %q ping interval must be between 0 and %s", peer.Name, MaxPingInterval)
	}
	return peer, nil
}

// DeviceConfig configures the inbound side of a node.
type DeviceConfig struct {
	relay.DeviceConfig
	TransportMode    uint8
	HandshakeTimeout time.Duration
	Direct           relay.DirectConfig
	Session          tunnel.SessionConfig
	Services         map[string]http.Handler
}

// DeviceOptions are the inbound settings replaced as a whole by
// SetDeviceOptions. Link URLs and services are managed separately.
type DeviceOptions struct {
	TransportMode    uint8
	HandshakeTimeout time.Duration
	Direct           relay.DirectConfig
	Session          tunnel.SessionConfig
	BackoffMin       time.Duration
	BackoffMax       time.Duration
}

// Config is the initial node configuration source. NewNode reads it once;
// later changes are made imperatively through Node methods (AddPeer /
// UpdatePeer / RemovePeer, link/service methods, SetDeviceOptions).
type Config interface {
	// Domain is the logical host suffix; empty means gateway.DefaultDomain.
	Domain() string
	Direct() relay.DirectConfig
	Peers() []PeerConfig
	Device() (*DeviceConfig, bool)
}

func directConfigured(cfg relay.DirectConfig) bool {
	return len(cfg.STUN) > 0 || cfg.Timeout != 0 || cfg.IncludeLoopback ||
		cfg.Policy != "" || cfg.RetryMin != 0 || cfg.RetryMax != 0
}

func applyDefaultDirect(cfg relay.ManagerConfig, def relay.DirectConfig) relay.ManagerConfig {
	if !directConfigured(cfg.Direct) {
		cfg.Direct = def
	}
	return cfg
}

func applyDeviceDefaultDirect(dev DeviceConfig, def relay.DirectConfig) DeviceConfig {
	if !directConfigured(dev.Direct) {
		dev.Direct = def
	}
	return dev
}

func findPeer(peers []PeerConfig, name string) (PeerConfig, bool) {
	for _, peer := range peers {
		if peer.Name == name {
			return peer, true
		}
	}
	return PeerConfig{}, false
}
