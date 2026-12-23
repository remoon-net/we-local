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

// DefaultTransportMode is advertised by profiles that allow both relay and
// direct transport.
const DefaultTransportMode = tunnel.TransportRelay | tunnel.TransportDirect

// Profile is a named transport policy shared by peers. The transport
// capabilities advertised in the handshake are derived from Direct.Policy.
type Profile struct {
	Direct relay.DirectConfig
}

func (p Profile) transportMode() uint8 {
	switch p.Direct.Policy {
	case relay.PolicyRelayOnly:
		return tunnel.TransportRelay
	case relay.PolicyDirectOnly:
		return tunnel.TransportDirect
	default:
		return DefaultTransportMode
	}
}

// PeerConfig configures one friend relationship. Profile names the transport
// policy to use; empty selects the node's default profile. IP is the source
// address exposed to inbound HTTP handlers for requests from this peer (default
// DefaultPeerIP). Pairing enables first-pairing inbound handshakes:
// PeerPublic may be empty and PairingCode is required; after a successful
// handshake the peer's static key is written back to PeerPublic and OnPaired is
// notified.
type PeerConfig struct {
	Name    string
	IP      string
	Profile string
	Pairing bool
	relay.ManagerConfig

	transportMode uint8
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
	return peer, nil
}

func normalizeProfiles(profiles map[string]Profile) map[string]Profile {
	out := make(map[string]Profile, len(profiles))
	for name, profile := range profiles {
		if profile.Direct.Policy == "" {
			profile.Direct.Policy = relay.PolicyAuto
		}
		out[name] = profile
	}
	return out
}

func resolvePeerProfile(peer PeerConfig, profiles map[string]Profile, defaultProfile string) (PeerConfig, error) {
	name := peer.Profile
	if name == "" {
		name = defaultProfile
	}
	if name == "" {
		return PeerConfig{}, fmt.Errorf("welocal: peer %q requires a profile", peer.Name)
	}
	profile, ok := profiles[name]
	if !ok {
		return PeerConfig{}, fmt.Errorf("welocal: peer %q profile %q not found", peer.Name, name)
	}
	peer.ManagerConfig.Direct = profile.Direct
	peer.transportMode = profile.transportMode()
	return peer, nil
}

// DeviceConfig configures the inbound side of a node.
type DeviceConfig struct {
	relay.DeviceConfig
	HandshakeTimeout time.Duration
	Session          tunnel.SessionConfig
	Services         map[string]http.Handler
}

// DeviceOptions are the inbound settings replaced as a whole by
// SetDeviceOptions. Link URLs and services are managed separately.
type DeviceOptions struct {
	HandshakeTimeout time.Duration
	Session          tunnel.SessionConfig
	BackoffMin       time.Duration
	BackoffMax       time.Duration
}

// Config is the initial node configuration source. NewNode reads it once;
// later changes are made imperatively through Node methods (AddPeer /
// UpdatePeer / RemovePeer, link/service methods, SetDeviceOptions, SetProfiles).
type Config interface {
	// Domain is the logical host suffix; empty means gateway.DefaultDomain.
	Domain() string
	// Profiles returns named transport policies keyed by profile name.
	Profiles() map[string]Profile
	// DefaultProfile names the profile used by peers without an explicit one.
	DefaultProfile() string
	Peers() []PeerConfig
	Device() (*DeviceConfig, bool)
}

func findPeer(peers []PeerConfig, name string) (PeerConfig, bool) {
	for _, peer := range peers {
		if peer.Name == name {
			return peer, true
		}
	}
	return PeerConfig{}, false
}
