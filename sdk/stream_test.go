package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"remoon.net/we-local/carrier"
	"remoon.net/we-local/gateway"
	"remoon.net/we-local/relay"
	"remoon.net/we-local/tunnel"
)

func newStreamTestEnv(t *testing.T) (*Node, *tunnel.Session) {
	t.Helper()
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	node, err := NewNode(&testConfig{})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.SetDeviceOptions(DeviceOptions{}); err != nil {
		t.Fatalf("SetDeviceOptions: %v", err)
	}
	if err := node.AddPeer(PeerConfig{
		Name: "alice",
		IP:   "127.0.0.9",
		ManagerConfig: relay.ManagerConfig{
			Dial: tunnel.DialConfig{
				Identity:    hostID,
				PeerPublic:  visitorID.Public,
				PairingCode: "123456",
			},
		},
	}); err != nil {
		t.Fatalf("AddPeer: %v", err)
	}

	p := carrier.NewMemoryPair(64)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		node.HandleCarrier(ctx, p.B)
		close(done)
	}()

	sess, err := tunnel.Dial(ctx, p.A, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
		Session:          tunnel.SessionConfig{IdleTimeout: -1},
	})
	if err != nil {
		cancel()
		t.Fatalf("tunnel.Dial: %v", err)
	}
	t.Cleanup(func() {
		_ = sess.Close()
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("HandleCarrier did not exit after session close")
		}
	})

	deadline := time.Now().Add(2 * time.Second)
	for {
		if st, ok := node.PeerStatus("alice"); ok && st.Inbound && st.Connected {
			return node, sess
		}
		if time.Now().After(deadline) {
			t.Fatal("inbound peer session not ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNodeOpenStream(t *testing.T) {
	node, sess := newStreamTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	out, err := node.OpenStream(ctx, "alice")
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer out.Close()
	in, err := sess.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	defer in.Close()

	payload := []byte("hello\x00world")
	if _, err := in.Write(payload); err != nil {
		t.Fatalf("raw write: %v", err)
	}
	buf := make([]byte, len(payload))
	if _, err := io.ReadFull(out, buf); err != nil {
		t.Fatalf("node read: %v", err)
	}
	if !bytes.Equal(buf, payload) {
		t.Fatalf("node read = %q, want %q", buf, payload)
	}

	reply := []byte("reply")
	if _, err := out.Write(reply); err != nil {
		t.Fatalf("node write: %v", err)
	}
	buf = make([]byte, len(reply))
	if _, err := io.ReadFull(in, buf); err != nil {
		t.Fatalf("raw read: %v", err)
	}
	if !bytes.Equal(buf, reply) {
		t.Fatalf("raw read = %q, want %q", buf, reply)
	}

	if _, err := node.OpenStream(ctx, "bob"); !errors.Is(err, gateway.ErrUnknownFriend) {
		t.Fatalf("unknown peer err = %v, want ErrUnknownFriend", err)
	}
	if _, err := node.OpenStream(ctx, ""); err == nil {
		t.Fatal("OpenStream accepted empty peer")
	}
}

func TestNodeListenRawStreams(t *testing.T) {
	node, sess := newStreamTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	raw, err := sess.OpenStream(ctx)
	if err != nil {
		t.Fatalf("raw OpenStream: %v", err)
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(3 * time.Second))

	type accepted struct {
		conn net.Conn
		err  error
	}
	ch := make(chan accepted, 1)
	go func() {
		conn, err := node.Listen().Accept()
		ch <- accepted{conn: conn, err: err}
	}()
	select {
	case got := <-ch:
		if got.err != nil {
			t.Fatalf("Listen.Accept: %v", got.err)
		}
		defer got.conn.Close()
		_ = got.conn.SetDeadline(time.Now().Add(3 * time.Second))
		if got.conn.RemoteAddr().String() != "127.0.0.9:0" {
			t.Fatalf("RemoteAddr = %q, want 127.0.0.9:0", got.conn.RemoteAddr())
		}
		payload := []byte("raw\x00data")
		if _, err := raw.Write(payload); err != nil {
			t.Fatalf("raw write: %v", err)
		}
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(got.conn, buf); err != nil {
			t.Fatalf("listener read: %v", err)
		}
		if !bytes.Equal(buf, payload) {
			t.Fatalf("listener read = %q, want %q", buf, payload)
		}
		closeWriter, ok := got.conn.(interface{ CloseWrite() error })
		if !ok {
			t.Fatal("accepted conn does not support CloseWrite")
		}
		if err := closeWriter.CloseWrite(); err != nil {
			t.Fatalf("listener CloseWrite: %v", err)
		}
		if _, err := io.ReadAll(raw); err != nil {
			t.Fatalf("raw read after peer half-close: %v", err)
		}
		if _, err := raw.Write([]byte("ok")); err != nil {
			t.Fatalf("raw write after peer half-close: %v", err)
		}
		buf = make([]byte, 2)
		if _, err := io.ReadFull(got.conn, buf); err != nil {
			t.Fatalf("listener read after half-close: %v", err)
		}
		if string(buf) != "ok" {
			t.Fatalf("listener read = %q, want ok", buf)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Listen did not accept inbound stream")
	}
}
