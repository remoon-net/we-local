package tunnel

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/flynn/noise"
	"golang.org/x/crypto/hkdf"

	"remoon.net/well-net/carrier"
)

const (
	protocolVersion     = 1
	keyTagLen           = 8
	maxHandshakeFrame   = 64 << 10
	firstPacketTimeout  = 5 * time.Second
	defaultHandshakeTTL = 10 * time.Second
)

// Transport capabilities advertised by the responder in msg2.
const (
	TransportRelay uint8 = 1 << iota
	TransportDirect
)

var (
	ErrHandshake     = errors.New("tunnel: handshake failed")
	ErrPairing       = errors.New("tunnel: pairing rejected")
	ErrUnknownKeyTag = errors.New("tunnel: unknown key tag")
	ErrDirectUnavail = errors.New("tunnel: direct transport unavailable")
)

var handshakePrologue = []byte("well-net3/1")

// Identity is one side of a relationship key pair.
type Identity struct {
	Private []byte
	Public  []byte
}

// GenerateIdentity creates a fresh X25519 relationship key pair.
func GenerateIdentity() (Identity, error) {
	kp, err := noiseCipherSuite().GenerateKeypair(rand.Reader)
	if err != nil {
		return Identity{}, err
	}
	return Identity{Private: kp.Private, Public: kp.Public}, nil
}

func noiseCipherSuite() noise.CipherSuite {
	return noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashBLAKE2s)
}

// KeyTag identifies the responder's relationship key without revealing it.
func KeyTag(publicKey []byte) [keyTagLen]byte {
	sum := sha256.Sum256(publicKey)
	var tag [keyTagLen]byte
	copy(tag[:], sum[:keyTagLen])
	return tag
}

// RelationshipID derives the stable session id both sides can compute from the
// relationship keys, so reconnects need no server-side storage.
func RelationshipID(identity Identity, peerPublic []byte) (string, error) {
	shared, err := noiseCipherSuite().DH(identity.Private, peerPublic)
	if err != nil {
		return "", err
	}
	raw := make([]byte, 10)
	if _, err := io.ReadFull(hkdf.New(sha256.New, shared, nil, []byte("well-net3 relationship id v1")), raw); err != nil {
		return "", err
	}
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw), nil
}

type hello struct {
	PublicKey   []byte `json:"pk"`
	PairingCode string `json:"code,omitempty"`
	ID          string `json:"id,omitempty"`
	Protocol    int    `json:"protocol"`
}

type helloAck struct {
	ID            string `json:"id"`
	TransportMode uint8  `json:"transport_mode"`
	Protocol      int    `json:"protocol"`
}

// DialConfig configures the visiting side.
type DialConfig struct {
	Identity         Identity
	PeerPublic       []byte
	PairingCode      string
	ID               string
	HandshakeTimeout time.Duration
	Session          SessionConfig
}

// AcceptTarget is resolved by key tag when a node hosts multiple relationship
// keys (existing friends plus pending invites).
type AcceptTarget struct {
	Identity      Identity
	PeerPublic    []byte
	TransportMode uint8
	// Verify authorizes msg1. Returning a non-nil error closes the connection
	// without sending msg2.
	Verify func(peerStatic []byte, pairingCode, sessionID string) (string, error)
}

// AcceptConfig configures the hosting side.
type AcceptConfig struct {
	Identity         Identity
	PeerPublic       []byte
	PairingCode      string
	TransportMode    uint8
	HandshakeTimeout time.Duration
	Session          SessionConfig
	// Resolve selects the relationship key by key tag. When nil, Identity is
	// used and the tag must match it.
	Resolve func(tag [keyTagLen]byte) (AcceptTarget, bool)
}

type handshakeResult struct {
	id            string
	transportMode uint8
	binding       []byte
}

func (c AcceptConfig) verifyPeer(h hello, peerStatic []byte) (string, error) {
	if h.Protocol != protocolVersion {
		return "", ErrHandshake
	}
	if !bytes.Equal(h.PublicKey, peerStatic) || !bytes.Equal(peerStatic, c.PeerPublic) {
		return "", ErrPairing
	}
	id, err := RelationshipID(c.Identity, peerStatic)
	if err != nil {
		return "", err
	}
	if h.ID != "" {
		if h.ID != id {
			return "", ErrPairing
		}
		return id, nil
	}
	if c.PairingCode == "" || h.PairingCode != c.PairingCode {
		return "", ErrPairing
	}
	return id, nil
}

func dialHandshake(ctx context.Context, c carrier.Carrier, cfg DialConfig) (handshakeResult, error) {
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:   noiseCipherSuite(),
		Pattern:       noise.HandshakeIK,
		Initiator:     true,
		Prologue:      handshakePrologue,
		StaticKeypair: noise.DHKey{Private: cfg.Identity.Private, Public: cfg.Identity.Public},
		PeerStatic:    cfg.PeerPublic,
	})
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: %v", ErrHandshake, err)
	}

	payload, err := json.Marshal(hello{
		PublicKey:   cfg.Identity.Public,
		PairingCode: cfg.PairingCode,
		ID:          cfg.ID,
		Protocol:    protocolVersion,
	})
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: %v", ErrHandshake, err)
	}
	msg1, _, _, err := hs.WriteMessage(nil, payload)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: %v", ErrHandshake, err)
	}

	tag := KeyTag(cfg.PeerPublic)
	frame := make([]byte, 1+keyTagLen+len(msg1))
	frame[0] = protocolVersion
	copy(frame[1:1+keyTagLen], tag[:])
	copy(frame[1+keyTagLen:], msg1)

	timeout := cfg.HandshakeTimeout
	if timeout <= 0 {
		timeout = defaultHandshakeTTL
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := c.WriteFrame(hctx, frame); err != nil {
		return handshakeResult{}, fmt.Errorf("%w: send msg1: %v", ErrHandshake, err)
	}
	frame2, err := c.ReadFrame(hctx)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: read msg2: %v", ErrHandshake, err)
	}
	if len(frame2) > maxHandshakeFrame {
		return handshakeResult{}, fmt.Errorf("%w: oversized msg2", ErrHandshake)
	}
	ackPayload, _, _, err := hs.ReadMessage(nil, frame2)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: msg2: %v", ErrHandshake, err)
	}
	var ack helloAck
	if err := json.Unmarshal(ackPayload, &ack); err != nil {
		return handshakeResult{}, fmt.Errorf("%w: ack payload: %v", ErrHandshake, err)
	}
	if ack.Protocol != protocolVersion || ack.ID == "" || ack.TransportMode == 0 {
		return handshakeResult{}, ErrHandshake
	}
	// Noise IK completes with msg2: the initiator's static key travelled in
	// msg1, so no msg3 exists and data may start immediately.
	return handshakeResult{
		id:            ack.ID,
		transportMode: ack.TransportMode,
		binding:       append([]byte(nil), hs.ChannelBinding()...),
	}, nil
}

func acceptHandshake(ctx context.Context, c carrier.Carrier, cfg AcceptConfig) (handshakeResult, error) {
	timeout := cfg.HandshakeTimeout
	if timeout <= 0 {
		timeout = defaultHandshakeTTL
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	firstCtx, firstCancel := context.WithTimeout(hctx, firstPacketTimeout)
	frame, err := c.ReadFrame(firstCtx)
	firstCancel()
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: read first packet: %v", ErrHandshake, err)
	}
	if len(frame) < 1+keyTagLen || len(frame) > maxHandshakeFrame {
		return handshakeResult{}, fmt.Errorf("%w: bad first packet", ErrHandshake)
	}
	if frame[0] != protocolVersion {
		return handshakeResult{}, fmt.Errorf("%w: version %d", ErrHandshake, frame[0])
	}
	var tag [keyTagLen]byte
	copy(tag[:], frame[1:1+keyTagLen])

	target := AcceptTarget{
		Identity:      cfg.Identity,
		PeerPublic:    cfg.PeerPublic,
		TransportMode: cfg.TransportMode,
	}
	if cfg.Resolve != nil {
		resolved, ok := cfg.Resolve(tag)
		if !ok {
			return handshakeResult{}, ErrUnknownKeyTag
		}
		target = resolved
	} else if tag != KeyTag(cfg.Identity.Public) {
		return handshakeResult{}, ErrUnknownKeyTag
	}

	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:   noiseCipherSuite(),
		Pattern:       noise.HandshakeIK,
		Initiator:     false,
		Prologue:      handshakePrologue,
		StaticKeypair: noise.DHKey{Private: target.Identity.Private, Public: target.Identity.Public},
		// IK lets the responder learn the initiator's static key from msg1, so
		// PeerStatic must stay empty here and is checked after msg1 is read.
	})
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: %v", ErrHandshake, err)
	}
	payload, _, _, err := hs.ReadMessage(nil, frame[1+keyTagLen:])
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: msg1: %v", ErrHandshake, err)
	}
	var h hello
	if err := json.Unmarshal(payload, &h); err != nil {
		return handshakeResult{}, fmt.Errorf("%w: hello payload: %v", ErrHandshake, err)
	}
	if !bytes.Equal(h.PublicKey, hs.PeerStatic()) {
		return handshakeResult{}, ErrPairing
	}

	var id string
	if target.Verify != nil {
		id, err = target.Verify(hs.PeerStatic(), h.PairingCode, h.ID)
	} else {
		targetCfg := AcceptConfig{
			Identity:    target.Identity,
			PeerPublic:  target.PeerPublic,
			PairingCode: cfg.PairingCode,
		}
		id, err = targetCfg.verifyPeer(h, hs.PeerStatic())
	}
	if err != nil {
		return handshakeResult{}, err
	}

	mode := target.TransportMode
	if mode == 0 {
		mode = TransportRelay
	}
	ackPayload, err := json.Marshal(helloAck{ID: id, TransportMode: mode, Protocol: protocolVersion})
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: ack payload: %v", ErrHandshake, err)
	}
	msg2, _, _, err := hs.WriteMessage(nil, ackPayload)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: msg2: %v", ErrHandshake, err)
	}
	if err := c.WriteFrame(hctx, msg2); err != nil {
		return handshakeResult{}, fmt.Errorf("%w: send msg2: %v", ErrHandshake, err)
	}

	return handshakeResult{
		id:            id,
		transportMode: mode,
		binding:       append([]byte(nil), hs.ChannelBinding()...),
	}, nil
}
