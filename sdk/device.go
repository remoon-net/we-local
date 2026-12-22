package sdk

import (
	"bytes"
	"crypto/subtle"
	"fmt"
	"sync"

	"remoon.net/we-local/tunnel"
)

type matchedPeer struct {
	mu         sync.Mutex
	name       string
	peerStatic []byte
}

func (m *matchedPeer) set(name string, peerStatic []byte) {
	m.mu.Lock()
	m.name = name
	m.peerStatic = append([]byte(nil), peerStatic...)
	m.mu.Unlock()
}

func (m *matchedPeer) get() (string, []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.name, append([]byte(nil), m.peerStatic...)
}

func acceptConfigFor(dev DeviceConfig, peers []PeerConfig) (tunnel.AcceptConfig, *matchedPeer, error) {
	matched := &matchedPeer{}
	type peerGroup struct {
		identity      tunnel.Identity
		transportMode uint8
		peers         []PeerConfig
	}
	groups := make(map[[8]byte]*peerGroup, len(peers))
	for _, peer := range peers {
		mode := peer.transportMode
		if mode == 0 {
			mode = DefaultTransportMode
		}
		tag := tunnel.KeyTag(peer.Dial.Identity.Public)
		g := groups[tag]
		if g == nil {
			groups[tag] = &peerGroup{
				identity:      peer.Dial.Identity,
				transportMode: mode,
				peers:         []PeerConfig{peer},
			}
			continue
		}
		if mode != g.transportMode {
			return tunnel.AcceptConfig{}, nil, fmt.Errorf("welocal: peers sharing an identity must use the same transportMode")
		}
		if !bytes.Equal(g.identity.Private, peer.Dial.Identity.Private) {
			return tunnel.AcceptConfig{}, nil, fmt.Errorf("welocal: peers sharing an identity public key have different private keys")
		}
		g.peers = append(g.peers, peer)
	}

	resolve := func(tag [8]byte) (tunnel.AcceptTarget, bool) {
		g, ok := groups[tag]
		if !ok {
			return tunnel.AcceptTarget{}, false
		}
		groupPeers := g.peers
		verify := func(peerStatic []byte, pairingCode string) ([]byte, error) {
			for _, peer := range groupPeers {
				if peer.Pairing {
					if len(peer.Dial.PairingCode) == 0 ||
						subtle.ConstantTimeCompare([]byte(peer.Dial.PairingCode), []byte(pairingCode)) != 1 {
						continue
					}
					matched.set(peer.Name, peerStatic)
					if len(peer.Dial.PSK) > 0 {
						return append([]byte(nil), peer.Dial.PSK...), nil
					}
					return nil, nil
				}
				if !bytes.Equal(peer.Dial.PeerPublic, peerStatic) {
					continue
				}
				if len(peer.Dial.PSK) > 0 {
					matched.set(peer.Name, peerStatic)
					return append([]byte(nil), peer.Dial.PSK...), nil
				}
				if len(peer.Dial.PairingCode) > 0 && subtle.ConstantTimeCompare([]byte(peer.Dial.PairingCode), []byte(pairingCode)) == 1 {
					matched.set(peer.Name, peerStatic)
					return nil, nil
				}
				return nil, tunnel.ErrPairing
			}
			return nil, tunnel.ErrPairing
		}
		return tunnel.AcceptTarget{
			Identity:      g.identity,
			TransportMode: g.transportMode,
			Verify:        verify,
		}, true
	}
	return tunnel.AcceptConfig{
		TransportMode:    DefaultTransportMode,
		HandshakeTimeout: dev.HandshakeTimeout,
		Session:          dev.Session,
		Resolve:          resolve,
	}, matched, nil
}
