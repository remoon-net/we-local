// Package sdk builds and runs a well-net node from a pluggable Config.
package sdk

import (
	"net/http"
	"time"

	"remoon.net/well-net/relay"
)

// PeerConfig configures one friend relationship. TransportMode overrides the
// device transport mode when non-zero.
type PeerConfig struct {
	Name string
	relay.ManagerConfig
	TransportMode uint8
}

// DeviceConfig configures the inbound side of a node.
type DeviceConfig struct {
	relay.DeviceConfig
	TransportMode    uint8
	HandshakeTimeout time.Duration
	Direct           relay.DirectConfig
	Services         map[string]http.Handler
}

// DeviceOptions are the inbound settings replaced as a whole by
// SetDeviceOptions. Link URLs and services are managed separately.
type DeviceOptions struct {
	TransportMode    uint8
	HandshakeTimeout time.Duration
	Direct           relay.DirectConfig
	BackoffMin       time.Duration
	BackoffMax       time.Duration
}

// Config is the initial node configuration source. NewNode reads it once;
// later changes are made imperatively through Node methods (AddPeer /
// UpdatePeer / RemovePeer, link/service methods, SetDeviceOptions).
type Config interface {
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
