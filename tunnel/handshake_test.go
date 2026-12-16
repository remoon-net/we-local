package tunnel

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"remoon.net/well-net/carrier"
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
	wantID, err := RelationshipID(host, visitor.Public)
	if err != nil {
		t.Fatalf("relationship id: %v", err)
	}
	if dialRes.id != wantID {
		t.Fatalf("id = %q, want %q", dialRes.id, wantID)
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
		Verify: func(peerStatic []byte, pairingCode, sessionID string) (string, error) {
			verified = true
			if !bytes.Equal(peerStatic, visitor.Public) {
				t.Errorf("verify peer static mismatch")
			}
			if pairingCode != "654321" {
				t.Errorf("pairing code = %q, want 654321", pairingCode)
			}
			id, err := RelationshipID(host, peerStatic)
			if err != nil {
				return "", err
			}
			if sessionID != "" && sessionID != id {
				return "", ErrPairing
			}
			return id, nil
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

func TestHandshakeDefaultTransportMode(t *testing.T) {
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

	dialRes, dialErr, _, acceptErr := runHandshake(t, dialCfg, acceptCfg)
	if dialErr != nil || acceptErr != nil {
		t.Fatalf("handshake failed: dial=%v accept=%v", dialErr, acceptErr)
	}
	if dialRes.transportMode != TransportRelay {
		t.Fatalf("transport mode = %d, want TransportRelay", dialRes.transportMode)
	}
}

func TestRelationshipIDDeterministic(t *testing.T) {
	ids := newIdentities(t, 2)
	a, b := ids[0], ids[1]

	ab, err := RelationshipID(a, b.Public)
	if err != nil {
		t.Fatalf("id ab: %v", err)
	}
	ba, err := RelationshipID(b, a.Public)
	if err != nil {
		t.Fatalf("id ba: %v", err)
	}
	if ab != ba {
		t.Fatalf("id mismatch: %q vs %q", ab, ba)
	}
	other, _ := GenerateIdentity()
	ac, err := RelationshipID(a, other.Public)
	if err != nil {
		t.Fatalf("id ac: %v", err)
	}
	if ab == ac {
		t.Fatal("different peers produced the same relationship id")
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
