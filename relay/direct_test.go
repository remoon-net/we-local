package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"remoon.net/well-f2f/carrier"
	"remoon.net/well-f2f/tunnel"
)

func serveEcho(ctx context.Context, sess *tunnel.Session, errs chan<- error) {
	for {
		stream, err := sess.AcceptStream(ctx)
		if err != nil {
			return
		}
		go func(s net.Conn) {
			defer s.Close()
			if _, err := io.Copy(s, s); err != nil && ctx.Err() == nil {
				select {
				case errs <- err:
				default:
				}
			}
		}(stream)
	}
}

func TestConnectDirectSwitchesSeamlessly(t *testing.T) {
	m := newMockLinker(t)
	hostID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate host identity: %v", err)
	}
	visitorID, err := tunnel.GenerateIdentity()
	if err != nil {
		t.Fatalf("generate visitor identity: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deviceErrs := make(chan error, 8)
	deviceSessCh := make(chan *tunnel.Session, 1)
	deviceDirectCh := make(chan error, 1)
	handler := func(hctx context.Context, c carrier.Carrier) {
		sess, err := tunnel.Accept(hctx, c, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay | tunnel.TransportDirect,
			HandshakeTimeout: 3 * time.Second,
		})
		if err != nil {
			select {
			case deviceErrs <- err:
			default:
			}
			return
		}
		defer sess.Close()
		deviceSessCh <- sess
		go serveEcho(hctx, sess, deviceErrs)
		deviceDirectCh <- ConnectDirect(hctx, sess, false, DirectConfig{
			IncludeLoopback: true,
			Timeout:         15 * time.Second,
		})
		<-hctx.Done()
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeDevice(ctx, DeviceConfig{
			LinkURL:    m.wsURL + "/api/salt/link/ep1/token-ep1",
			Handler:    handler,
			BackoffMin: 20 * time.Millisecond,
			BackoffMax: 50 * time.Millisecond,
		})
	}()
	m.waitLink(t, "ep1", 2*time.Second)

	dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
	defer dialCancel()
	c, err := DialWhip(dialCtx, m.wsURL+"/api/salt/whip/ep1")
	if err != nil {
		t.Fatalf("DialWhip: %v", err)
	}
	friendSess, err := tunnel.Dial(dialCtx, c, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("tunnel.Dial: %v", err)
	}
	defer friendSess.Close()

	var deviceSess *tunnel.Session
	select {
	case deviceSess = <-deviceSessCh:
	case err := <-deviceErrs:
		t.Fatalf("device accept: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("device session not established")
	}

	friendDirectCh := make(chan error, 1)
	go func() {
		friendDirectCh <- ConnectDirect(ctx, friendSess, true, DirectConfig{
			IncludeLoopback: true,
			Timeout:         15 * time.Second,
		})
	}()

	select {
	case err := <-friendDirectCh:
		if err != nil {
			t.Fatalf("friend ConnectDirect: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("friend ConnectDirect timed out")
	}
	select {
	case err := <-deviceDirectCh:
		if err != nil {
			t.Fatalf("device ConnectDirect: %v", err)
		}
	case err := <-deviceErrs:
		t.Fatalf("device error: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("device ConnectDirect timed out")
	}

	if !friendSess.DirectActive() || !deviceSess.DirectActive() {
		t.Fatalf("direct not active: friend=%v device=%v", friendSess.DirectActive(), deviceSess.DirectActive())
	}

	echo := func(payload []byte) {
		t.Helper()
		streamCtx, streamCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer streamCancel()
		stream, err := friendSess.OpenStream(streamCtx)
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		defer stream.Close()
		_ = stream.SetDeadline(time.Now().Add(5 * time.Second))
		writeDone := make(chan error, 1)
		go func() {
			_, err := stream.Write(payload)
			writeDone <- err
		}()
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(stream, got); err != nil {
			t.Fatalf("read echo: %v", err)
		}
		if err := <-writeDone; err != nil {
			t.Fatalf("write: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("echo payload mismatch")
		}
	}

	payload := make([]byte, 64<<10)
	for i := range payload {
		payload[i] = byte(i * 17)
	}
	echo(payload)

	deadline := time.Now().Add(5 * time.Second)
	for !(friendSess.RelayClosed() && deviceSess.RelayClosed()) {
		if time.Now().After(deadline) {
			t.Fatalf("relay not closed after direct switch: friend=%v device=%v",
				friendSess.RelayClosed(), deviceSess.RelayClosed())
		}
		time.Sleep(10 * time.Millisecond)
	}

	echo([]byte("after relay closed"))

	select {
	case err := <-deviceErrs:
		t.Fatalf("device error: %v", err)
	default:
	}

	cancel()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeDevice err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeDevice did not stop")
	}
}

func TestConnectDirectUnavailable(t *testing.T) {
	hostID, _ := tunnel.GenerateIdentity()
	visitorID, _ := tunnel.GenerateIdentity()
	p := carrier.NewMemoryPair(64)

	acceptCh := make(chan error, 1)
	var acceptSess *tunnel.Session
	go func() {
		sess, err := tunnel.Accept(context.Background(), p.A, tunnel.AcceptConfig{
			Identity:         hostID,
			PeerPublic:       visitorID.Public,
			PairingCode:      "123456",
			TransportMode:    tunnel.TransportRelay,
			HandshakeTimeout: 2 * time.Second,
		})
		acceptSess = sess
		acceptCh <- err
	}()
	dialSess, err := tunnel.Dial(context.Background(), p.B, tunnel.DialConfig{
		Identity:         visitorID,
		PeerPublic:       hostID.Public,
		PairingCode:      "123456",
		HandshakeTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := <-acceptCh; err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer dialSess.Close()
	defer acceptSess.Close()

	err = ConnectDirect(context.Background(), dialSess, true, DirectConfig{})
	if !errors.Is(err, tunnel.ErrDirectUnavail) {
		t.Fatalf("ConnectDirect err = %v, want ErrDirectUnavail", err)
	}
}
