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
	"log"
	"time"

	"github.com/flynn/noise"
	"golang.org/x/crypto/hkdf"

	"remoon.net/we-local/carrier"
)

const (
	protocolVersion     = 2
	keyTagLen           = 8
	pskSize             = 32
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
	ErrNoTransport   = errors.New("tunnel: transport mode 0 (neither relay nor direct supported)")
	ErrPSK           = errors.New("tunnel: invalid preshared key")
)

var handshakePrologue = []byte("well-net3/2")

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

// deriveSessionID computes the per-handshake session identifier shared by both
// sides from the Noise channel binding.
func deriveSessionID(binding []byte) (string, error) {
	raw := make([]byte, 10)
	if _, err := io.ReadFull(hkdf.New(sha256.New, binding, nil, []byte("well-net3 session id v1")), raw); err != nil {
		return "", err
	}
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw), nil
}

func validatePSK(psk []byte) error {
	if len(psk) == 0 {
		return nil
	}
	if len(psk) != pskSize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrPSK, len(psk), pskSize)
	}
	return nil
}

type hello struct {
	PublicKey   []byte `json:"pk"`
	PairingCode string `json:"code,omitempty"`
	Protocol    int    `json:"protocol"`
}

type helloAck struct {
	TransportMode uint8 `json:"transport_mode"`
	Protocol      int   `json:"protocol"`
}

// DialConfig configures the visiting side.
type DialConfig struct {
	Identity    Identity
	PeerPublic  []byte
	PairingCode string
	// PSK is the relationship preshared key obtained during first pairing. Nil
	// performs first pairing: the handshake uses IKpsk2 with a zero placeholder
	// and authorization relies on PairingCode and the static keys.
	PSK              []byte
	HandshakeTimeout time.Duration
	Session          SessionConfig
}

// AcceptTarget is resolved by key tag when a node hosts multiple relationship
// keys (existing friends plus pending invites).
type AcceptTarget struct {
	Identity      Identity
	PeerPublic    []byte
	PSK           []byte
	TransportMode uint8
	// Verify authorizes msg1 and returns the relationship PSK (nil on first
	// pairing). Returning a non-nil error closes the connection without
	// sending msg2. When a PSK is returned, it authenticates the initiator and
	// the pairing code is not checked.
	Verify func(peerStatic []byte, pairingCode string) (psk []byte, err error)
}

// AcceptConfig configures the hosting side.
type AcceptConfig struct {
	Identity    Identity
	PeerPublic  []byte
	PairingCode string
	// PSK is the relationship preshared key. When set the peer must present it
	// (Noise IKpsk2) and PairingCode is not checked.
	PSK              []byte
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
	pskActive     bool
}

func verifyTarget(target AcceptTarget, pairingCode string, h hello, peerStatic []byte) ([]byte, error) {
	if h.Protocol != protocolVersion {
		return nil, ErrHandshake
	}
	if !bytes.Equal(h.PublicKey, peerStatic) || !bytes.Equal(peerStatic, target.PeerPublic) {
		return nil, ErrPairing
	}
	if len(target.PSK) > 0 {
		return target.PSK, nil
	}
	if pairingCode == "" || h.PairingCode != pairingCode {
		return nil, ErrPairing
	}
	return nil, nil
}

func dialHandshake(ctx context.Context, c carrier.Carrier, cfg DialConfig) (handshakeResult, error) {
	if err := validatePSK(cfg.PSK); err != nil {
		return handshakeResult{}, err
	}
	psk := cfg.PSK
	if len(psk) == 0 {
		psk = make([]byte, pskSize)
	}
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:           noiseCipherSuite(),
		Pattern:               noise.HandshakeIK,
		Initiator:             true,
		Prologue:              handshakePrologue,
		PresharedKey:          psk,
		PresharedKeyPlacement: 2,
		StaticKeypair:         noise.DHKey{Private: cfg.Identity.Private, Public: cfg.Identity.Public},
		PeerStatic:            cfg.PeerPublic,
	})
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: %v", ErrHandshake, err)
	}

	payload, err := json.Marshal(hello{
		PublicKey:   cfg.Identity.Public,
		PairingCode: cfg.PairingCode,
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
	if ack.Protocol != protocolVersion {
		return handshakeResult{}, ErrHandshake
	}
	if ack.TransportMode == 0 {
		log.Printf("tunnel: closing connection: peer advertised transport mode 0 (neither relay nor direct supported)")
		return handshakeResult{}, ErrNoTransport
	}
	// Noise IK completes with msg2: the initiator's static key travelled in
	// msg1, so no msg3 exists and data may start immediately.
	binding := append([]byte(nil), hs.ChannelBinding()...)
	id, err := deriveSessionID(binding)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: session id: %v", ErrHandshake, err)
	}
	return handshakeResult{
		id:            id,
		transportMode: ack.TransportMode,
		binding:       binding,
		pskActive:     len(cfg.PSK) > 0,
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
		PSK:           cfg.PSK,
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
	if target.TransportMode == 0 {
		log.Printf("tunnel: closing connection: transport mode 0 (neither relay nor direct supported), key_tag=%x", tag)
		return handshakeResult{}, ErrNoTransport
	}

	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite:           noiseCipherSuite(),
		Pattern:               noise.HandshakeIK,
		Initiator:             false,
		Prologue:              handshakePrologue,
		PresharedKeyPlacement: 2,
		StaticKeypair:         noise.DHKey{Private: target.Identity.Private, Public: target.Identity.Public},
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

	var psk []byte
	if target.Verify != nil {
		psk, err = target.Verify(hs.PeerStatic(), h.PairingCode)
	} else {
		psk, err = verifyTarget(target, cfg.PairingCode, h, hs.PeerStatic())
	}
	if err != nil {
		return handshakeResult{}, err
	}
	if err := validatePSK(psk); err != nil {
		return handshakeResult{}, err
	}
	pskActive := len(psk) > 0
	if !pskActive {
		psk = make([]byte, pskSize)
	}
	if err := hs.SetPresharedKey(psk); err != nil {
		return handshakeResult{}, fmt.Errorf("%w: psk: %v", ErrHandshake, err)
	}

	mode := target.TransportMode
	ackPayload, err := json.Marshal(helloAck{TransportMode: mode, Protocol: protocolVersion})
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

	binding := append([]byte(nil), hs.ChannelBinding()...)
	id, err := deriveSessionID(binding)
	if err != nil {
		return handshakeResult{}, fmt.Errorf("%w: session id: %v", ErrHandshake, err)
	}
	return handshakeResult{
		id:            id,
		transportMode: mode,
		binding:       binding,
		pskActive:     pskActive,
	}, nil
}
