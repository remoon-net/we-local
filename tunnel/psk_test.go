package tunnel

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
)

func newPSKSessionPair(t *testing.T, p *carrier.MemoryPair, dialCfg DialConfig, acceptCfg AcceptConfig) (*Session, *Session) {
	t.Helper()
	type outcome struct {
		sess *Session
		err  error
	}
	acceptCh := make(chan outcome, 1)
	go func() {
		s, err := Accept(context.Background(), p.A, acceptCfg)
		acceptCh <- outcome{sess: s, err: err}
	}()
	dialSess, err := Dial(context.Background(), p.B, dialCfg)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("accept: %v", res.err)
	}
	t.Cleanup(func() {
		_ = dialSess.Close()
		_ = res.sess.Close()
	})
	return dialSess, res.sess
}

func firstPairingSessions(t *testing.T) (*Session, *Session, Identity, Identity) {
	t.Helper()
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]
	friend, device := newPSKSessionPair(t, carrier.NewMemoryPair(64),
		DialConfig{
			Identity:         visitor,
			PeerPublic:       host.Public,
			PairingCode:      "123456",
			HandshakeTimeout: 2 * time.Second,
		},
		AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    TransportRelay | TransportDirect,
			HandshakeTimeout: 2 * time.Second,
		},
	)
	return friend, device, host, visitor
}

func TestPSKExchangeAndReconnect(t *testing.T) {
	friend, device, host, visitor := firstPairingSessions(t)
	if friend.HasPSK() || device.HasPSK() {
		t.Fatal("first-pairing session unexpectedly used PSK")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	psk, err := GeneratePSK()
	if err != nil {
		t.Fatalf("generate psk: %v", err)
	}
	if len(psk) != PSKSize {
		t.Fatalf("psk length = %d, want %d", len(psk), PSKSize)
	}
	if err := device.SendPSK(ctx, psk[:PSKSize-1]); !errors.Is(err, ErrPSK) {
		t.Fatalf("short psk err = %v, want ErrPSK", err)
	}

	sendErr := make(chan error, 1)
	go func() { sendErr <- device.SendPSK(ctx, psk) }()

	var stored []byte
	if err := friend.RecvPSK(ctx, func(p []byte) error {
		stored = append([]byte(nil), p...)
		return nil
	}); err != nil {
		t.Fatalf("recv psk: %v", err)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("send psk: %v", err)
	}
	if !bytes.Equal(stored, psk) {
		t.Fatal("stored psk mismatch")
	}

	friend2, device2 := newPSKSessionPair(t, carrier.NewMemoryPair(64),
		DialConfig{
			Identity:         visitor,
			PeerPublic:       host.Public,
			PSK:              stored,
			HandshakeTimeout: 2 * time.Second,
		},
		AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PSK:              psk,
			TransportMode:    TransportRelay | TransportDirect,
			HandshakeTimeout: 2 * time.Second,
		},
	)
	if !friend2.HasPSK() || !device2.HasPSK() {
		t.Fatal("reconnect session did not use PSK")
	}
	if friend2.ID() != device2.ID() {
		t.Fatalf("session id mismatch: %q vs %q", friend2.ID(), device2.ID())
	}

	fstream, dstream := openStreamPair(t, friend2, device2)
	_ = fstream.SetDeadline(time.Now().Add(2 * time.Second))
	_ = dstream.SetDeadline(time.Now().Add(2 * time.Second))
	msg := []byte("psk session")
	if _, err := fstream.Write(msg); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(dstream, got); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, msg) {
		t.Fatalf("read = %q, want %q", got, msg)
	}
}

func TestRecvPSKPersistenceFailure(t *testing.T) {
	friend, device, _, _ := firstPairingSessions(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	psk, err := GeneratePSK()
	if err != nil {
		t.Fatalf("generate psk: %v", err)
	}
	sendErr := make(chan error, 1)
	go func() { sendErr <- device.SendPSK(ctx, psk) }()

	storeErr := errors.New("disk full")
	if err := friend.RecvPSK(ctx, func([]byte) error { return storeErr }); !errors.Is(err, storeErr) {
		t.Fatalf("recv psk err = %v, want %v", err, storeErr)
	}
	select {
	case err := <-sendErr:
		if !errors.Is(err, ErrPSK) {
			t.Fatalf("send psk err = %v, want ErrPSK", err)
		}
	case <-ctx.Done():
		t.Fatal("SendPSK did not receive the persistence failure")
	}
}

func TestPSKControlIsolatedFromControlQueue(t *testing.T) {
	friend, device, _, _ := firstPairingSessions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	psk, err := GeneratePSK()
	if err != nil {
		t.Fatalf("generate psk: %v", err)
	}

	sendErr := make(chan error, 1)
	go func() {
		err := device.SendControl(ctx, "ping", []byte(`{"x":1}`))
		if err == nil {
			err = device.SendPSK(ctx, psk)
		}
		sendErr <- err
	}()

	if err := friend.RecvPSK(ctx, nil); err != nil {
		t.Fatalf("recv psk: %v", err)
	}
	typ, payload, err := friend.RecvControl(ctx)
	if err != nil {
		t.Fatalf("recv control: %v", err)
	}
	if typ != "ping" || string(payload) != `{"x":1}` {
		t.Fatalf("control = %q %q", typ, payload)
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("send: %v", err)
	}
}
