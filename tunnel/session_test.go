package tunnel

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"remoon.net/well-f2f/carrier"
)

func newSessionPair(t *testing.T) (*Session, *Session) {
	t.Helper()
	p := carrier.NewMemoryPair(64)
	return newSessionPairWith(t, p.A, p.B)
}

func newSessionPairWith(t *testing.T, hostCarrier, visitorCarrier carrier.Carrier) (*Session, *Session) {
	t.Helper()
	return newSessionPairWithMode(t, hostCarrier, visitorCarrier, TransportRelay|TransportDirect)
}

func newSessionPairWithMode(t *testing.T, hostCarrier, visitorCarrier carrier.Carrier, mode uint8) (*Session, *Session) {
	t.Helper()
	ids := newIdentities(t, 2)
	host, visitor := ids[0], ids[1]

	type outcome struct {
		sess *Session
		err  error
	}
	acceptCh := make(chan outcome, 1)
	go func() {
		s, err := Accept(context.Background(), hostCarrier, AcceptConfig{
			Identity:         host,
			PeerPublic:       visitor.Public,
			PairingCode:      "123456",
			TransportMode:    mode,
			HandshakeTimeout: 2 * time.Second,
		})
		acceptCh <- outcome{sess: s, err: err}
	}()

	dialSess, err := Dial(context.Background(), visitorCarrier, DialConfig{
		Identity:         visitor,
		PeerPublic:       host.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
	})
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

func openStreamPair(t *testing.T, dialSess, acceptSess *Session) (net.Conn, net.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	dialStream, err := dialSess.OpenStream(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	acceptStream, err := acceptSess.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("accept stream: %v", err)
	}
	t.Cleanup(func() {
		_ = dialStream.Close()
		_ = acceptStream.Close()
	})
	return dialStream, acceptStream
}

func TestSessionTransferOverMemoryCarrier(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	if dialSess.ID() != acceptSess.ID() {
		t.Fatalf("session id mismatch: %q vs %q", dialSess.ID(), acceptSess.ID())
	}
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	if err := dialStream.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if err := acceptStream.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}

	const msg = "hello tunnel"
	if _, err := dialStream.Write([]byte(msg)); err != nil {
		t.Fatalf("dial write: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(acceptStream, buf); err != nil {
		t.Fatalf("accept read: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("accept read = %q, want %q", buf, msg)
	}

	const reply = "hi back"
	if _, err := acceptStream.Write([]byte(reply)); err != nil {
		t.Fatalf("accept write: %v", err)
	}
	rbuf := make([]byte, len(reply))
	if _, err := io.ReadFull(dialStream, rbuf); err != nil {
		t.Fatalf("dial read: %v", err)
	}
	if string(rbuf) != reply {
		t.Fatalf("dial read = %q, want %q", rbuf, reply)
	}
}

func TestSessionLargePayload(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	if err := dialStream.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if err := acceptStream.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}

	payload := make([]byte, 40<<10)
	for i := range payload {
		payload[i] = byte(i * 31)
	}
	writeDone := make(chan error, 1)
	go func() {
		_, err := dialStream.Write(payload)
		writeDone <- err
	}()

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(acceptStream, got); err != nil {
		t.Fatalf("read large payload: %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("write large payload: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("large payload mismatch")
	}
}

func TestSessionCloseUnblocksPeerRead(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	_, acceptStream := openStreamPair(t, dialSess, acceptSess)

	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, err := acceptStream.Read(buf)
		readDone <- err
	}()

	select {
	case err := <-readDone:
		t.Fatalf("read returned early: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	if err := dialSess.Close(); err != nil {
		t.Fatalf("close dial: %v", err)
	}
	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("read after peer close returned nil error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read stayed blocked after peer close")
	}
	select {
	case <-acceptSess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("accept session did not close after peer closed")
	}
}

func TestSessionCloseIdempotent(t *testing.T) {
	dialSess, _ := newSessionPair(t)
	_ = dialSess.Close()
	_ = dialSess.Close()
	if !dialSess.isClosing() {
		t.Fatal("session not marked closing")
	}
}
