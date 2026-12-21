package tunnel

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"remoon.net/well-f2f/carrier"
)

type handshakeOutcome struct {
	res handshakeResult
	err error
}

func runHandshake(t *testing.T, dialCfg DialConfig, acceptCfg AcceptConfig) (handshakeResult, error, handshakeResult, error) {
	t.Helper()
	p := carrier.NewMemoryPair(8)
	acceptCh := make(chan handshakeOutcome, 1)
	go func() {
		res, err := acceptHandshake(context.Background(), p.A, acceptCfg)
		if err != nil {
			_ = p.A.Close()
		}
		acceptCh <- handshakeOutcome{res: res, err: err}
	}()
	dialRes, dialErr := dialHandshake(context.Background(), p.B, dialCfg)
	if dialErr != nil {
		_ = p.B.Close()
	}
	select {
	case out := <-acceptCh:
		return dialRes, dialErr, out.res, out.err
	case <-time.After(2 * time.Second):
		t.Fatal("accept handshake did not return")
		return handshakeResult{}, nil, handshakeResult{}, nil
	}
}

func newIdentities(t *testing.T, n int) []Identity {
	t.Helper()
	ids := make([]Identity, n)
	for i := range ids {
		id, err := GenerateIdentity()
		if err != nil {
			t.Fatalf("generate identity: %v", err)
		}
		ids[i] = id
	}
	return ids
}

func TestHandshakeRoundTrip(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]

	dialCfg := DialConfig{
		Identity:    visitor,
		PeerPublic:  host.Public,
		PairingCode: "123456",
	}
	acceptCfg := AcceptConfig{
		Identity:      host,
		PeerPublic:    visitor.Public,
		PairingCode:   "123456",
		TransportMode: TransportRelay | TransportDirect,
	}

	dialRes, dialErr, acceptRes, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if dialErr != nil {
		t.Fatalf("dial handshake: %v", dialErr)
	}
	if acceptErr != nil {
		t.Fatalf("accept handshake: %v", acceptErr)
	}
	if dialRes.id == "" || dialRes.id != acceptRes.id {
		t.Fatalf("id mismatch: dial=%q accept=%q", dialRes.id, acceptRes.id)
	}
	if dialRes.pskActive || acceptRes.pskActive {
		t.Fatal("first-pairing handshake reported an active PSK")
	}
	if dialRes.transportMode != TransportRelay|TransportDirect || acceptRes.transportMode != dialRes.transportMode {
		t.Fatalf("transport mode mismatch: dial=%d accept=%d", dialRes.transportMode, acceptRes.transportMode)
	}
	if len(dialRes.binding) == 0 || !bytes.Equal(dialRes.binding, acceptRes.binding) {
		t.Fatalf("channel binding mismatch")
	}
}

func TestHandshakeRejectsWrongPairingCode(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]

	dialCfg := DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "222222",
		HandshakeTimeout: 500 * time.Millisecond,
	}
	acceptCfg := AcceptConfig{
		Identity:         host,
		PeerPublic:       visitor.Public,
		PairingCode:      "111111",
		TransportMode:    TransportRelay,
		HandshakeTimeout: 500 * time.Millisecond,
	}

	_, dialErr, _, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if !errors.Is(acceptErr, ErrPairing) {
		t.Fatalf("accept err = %v, want ErrPairing", acceptErr)
	}
	if dialErr == nil {
		t.Fatal("dial succeeded with wrong pairing code")
	}
}

func TestHandshakeRejectsUnknownKeyTag(t *testing.T) {
	ids := newIdentities(t, 3)
	host, visitor, stranger := ids[0], ids[1], ids[2]

	dialCfg := DialConfig{
		Identity:         visitor,
		PeerPublic:       stranger.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 500 * time.Millisecond,
	}
	acceptCfg := AcceptConfig{
		Identity:         host,
		PeerPublic:       visitor.Public,
		PairingCode:      "123456",
		TransportMode:    TransportRelay,
		HandshakeTimeout: 500 * time.Millisecond,
	}

	_, dialErr, _, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if !errors.Is(acceptErr, ErrUnknownKeyTag) {
		t.Fatalf("accept err = %v, want ErrUnknownKeyTag", acceptErr)
	}
	if dialErr == nil {
		t.Fatal("dial succeeded with unknown key tag")
	}
}

func TestHandshakeRejectsUnknownPeerKey(t *testing.T) {
	ids := newIdentities(t, 3)
	host, visitor, other := ids[0], ids[1], ids[2]

	dialCfg := DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 500 * time.Millisecond,
	}
	acceptCfg := AcceptConfig{
		Identity:         host,
		PeerPublic:       other.Public,
		PairingCode:      "123456",
		TransportMode:    TransportRelay,
		HandshakeTimeout: 500 * time.Millisecond,
	}

	_, dialErr, _, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if !errors.Is(acceptErr, ErrPairing) {
		t.Fatalf("accept err = %v, want ErrPairing", acceptErr)
	}
	if dialErr == nil {
		t.Fatal("dial succeeded with mismatched peer key")
	}
}

func TestHandshakeResolveTarget(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	var verified bool

	target := AcceptTarget{
		Identity:      host,
		PeerPublic:    visitor.Public,
		TransportMode: TransportRelay | TransportDirect,
		Verify: func(peerStatic []byte, pairingCode string) ([]byte, error) {
			verified = true
			if !bytes.Equal(peerStatic, visitor.Public) {
				t.Errorf("verify peer static mismatch")
			}
			if pairingCode != "654321" {
				t.Errorf("pairing code = %q, want 654321", pairingCode)
			}
			return nil, nil
		},
	}

	acceptCfg := AcceptConfig{
		Resolve: func(tag [keyTagLen]byte) (AcceptTarget, bool) {
			if tag == KeyTag(host.Public) {
				return target, true
			}
			return AcceptTarget{}, false
		},
		HandshakeTimeout: time.Second,
	}
	dialCfg := DialConfig{
		Identity:    visitor,
		PeerPublic:  host.Public,
		PairingCode: "654321",
	}

	dialRes, dialErr, acceptRes, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if dialErr != nil || acceptErr != nil {
		t.Fatalf("handshake failed: dial=%v accept=%v", dialErr, acceptErr)
	}
	if !verified {
		t.Fatal("Verify was not called")
	}
	if dialRes.id != acceptRes.id {
		t.Fatalf("id mismatch: dial=%q accept=%q", dialRes.id, acceptRes.id)
	}
	if dialRes.transportMode != TransportRelay|TransportDirect {
		t.Fatalf("transport mode = %d, want %d", dialRes.transportMode, TransportRelay|TransportDirect)
	}
}

func TestHandshakeWithPSK(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	psk, err := GeneratePSK()
	if err != nil {
		t.Fatalf("generate psk: %v", err)
	}

	dialCfg := DialConfig{
		Identity:   visitor,
		PeerPublic: host.Public,
		PSK:        psk,
	}
	acceptCfg := AcceptConfig{
		Identity:      host,
		PeerPublic:    visitor.Public,
		PSK:           psk,
		TransportMode: TransportRelay | TransportDirect,
	}

	dialRes, dialErr, acceptRes, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if dialErr != nil || acceptErr != nil {
		t.Fatalf("handshake failed: dial=%v accept=%v", dialErr, acceptErr)
	}
	if !dialRes.pskActive || !acceptRes.pskActive {
		t.Fatal("handshake with PSK did not report an active PSK")
	}
	if dialRes.id != acceptRes.id {
		t.Fatalf("id mismatch: dial=%q accept=%q", dialRes.id, acceptRes.id)
	}
}

func TestHandshakeVerifyReturnsPSK(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	psk, err := GeneratePSK()
	if err != nil {
		t.Fatalf("generate psk: %v", err)
	}

	target := AcceptTarget{
		Identity:      host,
		PeerPublic:    visitor.Public,
		TransportMode: TransportRelay | TransportDirect,
		Verify: func(peerStatic []byte, pairingCode string) ([]byte, error) {
			if pairingCode != "" {
				return nil, ErrPairing
			}
			return psk, nil
		},
	}
	acceptCfg := AcceptConfig{
		Resolve: func(tag [keyTagLen]byte) (AcceptTarget, bool) {
			if tag == KeyTag(host.Public) {
				return target, true
			}
			return AcceptTarget{}, false
		},
		HandshakeTimeout: time.Second,
	}
	dialCfg := DialConfig{
		Identity:   visitor,
		PeerPublic: host.Public,
		PSK:        psk,
	}

	_, dialErr, acceptRes, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if dialErr != nil || acceptErr != nil {
		t.Fatalf("handshake failed: dial=%v accept=%v", dialErr, acceptErr)
	}
	if !acceptRes.pskActive {
		t.Fatal("Verify-returned PSK not marked active")
	}
}

func TestHandshakeRejectsWrongPSK(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	pskA, _ := GeneratePSK()
	pskB, _ := GeneratePSK()

	dialCfg := DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PSK:              pskA,
		HandshakeTimeout: 500 * time.Millisecond,
	}
	acceptCfg := AcceptConfig{
		Identity:         host,
		PeerPublic:       visitor.Public,
		PSK:              pskB,
		TransportMode:    TransportRelay,
		HandshakeTimeout: 500 * time.Millisecond,
	}

	_, dialErr, _, _ := runHandshake(t, dialCfg, acceptCfg)
	if !errors.Is(dialErr, ErrHandshake) {
		t.Fatalf("dial err = %v, want ErrHandshake", dialErr)
	}
}

func TestHandshakeRejectsInvalidPSK(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	short := make([]byte, PSKSize-1)

	_, dialErr, _, _ := runHandshake(t,
		DialConfig{Identity: visitor, PeerPublic: host.Public, PSK: short},
		AcceptConfig{Identity: host, PeerPublic: visitor.Public, PSK: short, TransportMode: TransportRelay},
	)
	if !errors.Is(dialErr, ErrPSK) {
		t.Fatalf("dial err = %v, want ErrPSK", dialErr)
	}
}

func TestHandshakeRejectsZeroTransportMode(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]

	dialCfg := DialConfig{
		Identity:    visitor,
		PeerPublic:  host.Public,
		PairingCode: "123456",
	}
	acceptCfg := AcceptConfig{
		Identity:    host,
		PeerPublic:  visitor.Public,
		PairingCode: "123456",
	}

	_, dialErr, _, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if !errors.Is(acceptErr, ErrNoTransport) {
		t.Fatalf("accept err = %v, want ErrNoTransport", acceptErr)
	}
	if dialErr == nil {
		t.Fatal("dial succeeded with transport mode 0")
	}
}

func TestHandshakeRejectsEmptyCredentials(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]

	_, dialErr, _, acceptErr := runHandshake(t,
		DialConfig{Identity: visitor, PeerPublic: host.Public, HandshakeTimeout: 500 * time.Millisecond},
		AcceptConfig{Identity: host, PeerPublic: visitor.Public, TransportMode: TransportRelay, HandshakeTimeout: 500 * time.Millisecond},
	)
	if !errors.Is(acceptErr, ErrPairing) {
		t.Fatalf("accept err = %v, want ErrPairing", acceptErr)
	}
	if dialErr == nil {
		t.Fatal("dial succeeded without pairing code or PSK")
	}
}

func TestSessionIDsDifferPerHandshake(t *testing.T) {
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	dialCfg := DialConfig{Identity: visitor, PeerPublic: host.Public, PairingCode: "123456"}
	acceptCfg := AcceptConfig{Identity: host, PeerPublic: visitor.Public, PairingCode: "123456", TransportMode: TransportRelay}

	first, _, _, _ := runHandshake(t, dialCfg, acceptCfg)
	second, _, _, _ := runHandshake(t, dialCfg, acceptCfg)
	if first.id == "" || second.id == "" {
		t.Fatal("empty session id")
	}
	if first.id == second.id {
		t.Fatalf("session id reused across handshakes: %q", first.id)
	}
}

func TestRecordCipherRoundTrip(t *testing.T) {
	binding := []byte("0123456789abcdef0123456789abcdef")
	initiator, err := newRecordCipher(binding, true)
	if err != nil {
		t.Fatalf("initiator cipher: %v", err)
	}
	responder, err := newRecordCipher(binding, false)
	if err != nil {
		t.Fatalf("responder cipher: %v", err)
	}

	plaintext := []byte("secret payload that must not appear in ciphertext")
	for i := 0; i < 3; i++ {
		frame, err := initiator.seal(recordData, plaintext)
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
		if bytes.Contains(frame, plaintext) {
			t.Fatal("ciphertext leaks plaintext")
		}
		kind, got, err := responder.open(frame)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if kind != recordData || !bytes.Equal(got, plaintext) {
			t.Fatalf("open = kind %d %q", kind, got)
		}
	}

	controlFrame, err := responder.seal(recordControl, []byte("control"))
	if err != nil {
		t.Fatalf("seal control: %v", err)
	}
	kind, got, err := initiator.open(controlFrame)
	if err != nil {
		t.Fatalf("open control: %v", err)
	}
	if kind != recordControl || string(got) != "control" {
		t.Fatalf("control open = kind %d %q", kind, got)
	}
}

func TestRecordCipherReplayAndTamper(t *testing.T) {
	binding := []byte("feedfacefeedfacefeedfacefeedface")
	initiator, _ := newRecordCipher(binding, true)
	responder, _ := newRecordCipher(binding, false)

	frame, err := initiator.seal(recordData, []byte("payload"))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if _, _, err := responder.open(frame); err != nil {
		t.Fatalf("first open: %v", err)
	}
	if _, _, err := responder.open(frame); !errors.Is(err, errRecordReuse) {
		t.Fatalf("replay err = %v, want errRecordReuse", err)
	}

	tampered := append([]byte(nil), frame...)
	tampered[len(tampered)-1] ^= 0xff
	freshResponder, _ := newRecordCipher(binding, false)
	if _, _, err := freshResponder.open(tampered); !errors.Is(err, errBadRecord) {
		t.Fatalf("tamper err = %v, want errBadRecord", err)
	}
}

func TestDeriveConv(t *testing.T) {
	binding := []byte("some channel binding")
	a, err := deriveConv(binding)
	if err != nil {
		t.Fatalf("deriveConv: %v", err)
	}
	b, _ := deriveConv(binding)
	if a != b {
		t.Fatalf("conv not deterministic: %d vs %d", a, b)
	}
	if a == 0 {
		t.Fatal("conv must not be zero")
	}
}
