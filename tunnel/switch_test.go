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

func setupDirectSessionPair(t *testing.T) (*Session, *Session, *carrier.MemoryPair) {
	t.Helper()
	dialSess, acceptSess := newSessionPair(t)
	direct := carrier.NewMemoryPair(64)
	if err := dialSess.UseDirect(direct.B); err != nil {
		t.Fatalf("dial UseDirect: %v", err)
	}
	if err := acceptSess.UseDirect(direct.A); err != nil {
		t.Fatalf("accept UseDirect: %v", err)
	}
	return dialSess, acceptSess, direct
}

func TestSessionSwitchToDirectNoDataLoss(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	deadline := time.Now().Add(5 * time.Second)
	_ = dialStream.SetDeadline(deadline)
	_ = acceptStream.SetDeadline(deadline)

	writeAndRead := func(w io.Writer, r io.Reader, data []byte, label string) {
		t.Helper()
		writeDone := make(chan error, 1)
		go func() {
			_, err := w.Write(data)
			writeDone <- err
		}()
		got := make([]byte, len(data))
		if _, err := io.ReadFull(r, got); err != nil {
			t.Fatalf("%s read: %v", label, err)
		}
		if err := <-writeDone; err != nil {
			t.Fatalf("%s write: %v", label, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("%s payload mismatch", label)
		}
	}

	before := []byte("before switch")
	writeAndRead(dialStream, acceptStream, before, "relay")
	if dialSess.DirectActive() || acceptSess.DirectActive() {
		t.Fatal("direct should not be active yet")
	}

	direct := carrier.NewMemoryPair(64)
	if err := dialSess.UseDirect(direct.B); err != nil {
		t.Fatalf("dial UseDirect: %v", err)
	}
	if err := acceptSess.UseDirect(direct.A); err != nil {
		t.Fatalf("accept UseDirect: %v", err)
	}

	after := bytes.Repeat([]byte("after switch"), 512) // ~6 KiB across several KCP segments
	writeAndRead(dialStream, acceptStream, after, "direct")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := dialSess.WaitDirectFirst(ctx); err != nil {
		t.Fatalf("dial WaitDirectFirst: %v", err)
	}
	if err := acceptSess.WaitDirectFirst(ctx); err != nil {
		t.Fatalf("accept WaitDirectFirst: %v", err)
	}
	if !dialSess.DirectActive() || !acceptSess.DirectActive() {
		t.Fatal("direct should be active after switch")
	}

	if err := dialSess.CloseRelay(); err != nil {
		t.Fatalf("dial CloseRelay: %v", err)
	}
	if err := acceptSess.CloseRelay(); err != nil {
		t.Fatalf("accept CloseRelay: %v", err)
	}
	if err := dialSess.CloseRelay(); err != nil {
		t.Fatalf("dial CloseRelay idempotent: %v", err)
	}
	if !dialSess.RelayClosed() || !acceptSess.RelayClosed() {
		t.Fatal("relay should be marked closed")
	}

	directOnly := []byte("only through direct now")
	writeAndRead(dialStream, acceptStream, directOnly, "direct-only")

	ctlCtx, ctlCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer ctlCancel()
	if err := dialSess.SendControl(ctlCtx, "ping", []byte(`{"n":1}`)); err != nil {
		t.Fatalf("send control after switch: %v", err)
	}
	typ, payload, err := acceptSess.RecvControl(ctlCtx)
	if err != nil {
		t.Fatalf("recv control after switch: %v", err)
	}
	if typ != "ping" || string(payload) != `{"n":1}` {
		t.Fatalf("control after switch = %q %s", typ, payload)
	}
}

func TestSessionDirectWriteFailureFallsBackToRelay(t *testing.T) {
	dialSess, acceptSess, direct := setupDirectSessionPair(t)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	deadline := time.Now().Add(5 * time.Second)
	_ = dialStream.SetDeadline(deadline)
	_ = acceptStream.SetDeadline(deadline)

	if _, err := dialStream.Write([]byte("over direct")); err != nil {
		t.Fatalf("write over direct: %v", err)
	}
	got := make([]byte, len("over direct"))
	if _, err := io.ReadFull(acceptStream, got); err != nil {
		t.Fatalf("read over direct: %v", err)
	}

	// Break the direct carrier; the next write must fall back to the relay.
	_ = direct.A.Close()

	fallback := []byte("fallback to relay")
	writeDone := make(chan error, 1)
	go func() {
		_, err := dialStream.Write(fallback)
		writeDone <- err
	}()
	rgot := make([]byte, len(fallback))
	if _, err := io.ReadFull(acceptStream, rgot); err != nil {
		t.Fatalf("read fallback: %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("write fallback: %v", err)
	}
	if !bytes.Equal(rgot, fallback) {
		t.Fatalf("fallback payload = %q, want %q", rgot, fallback)
	}
	if dialSess.DirectActive() {
		t.Fatal("dial should have detached the broken direct carrier")
	}
}

func TestSessionUseDirectUnavailable(t *testing.T) {
	p := carrier.NewMemoryPair(16)
	dialSess, _ := newSessionPairWithMode(t, p.A, p.B, TransportRelay)
	direct := carrier.NewMemoryPair(16)
	err := dialSess.UseDirect(direct.B)
	if !errors.Is(err, ErrDirectUnavail) {
		t.Fatalf("UseDirect err = %v, want ErrDirectUnavail", err)
	}
}

func TestSessionRequireDirectBlocksRelayData(t *testing.T) {
	dialSess, acceptSess := newSessionPair(t)
	dialStream, acceptStream := openStreamPair(t, dialSess, acceptSess)
	dialSess.RequireDirect()

	if _, err := acceptStream.Write([]byte("from-accept")); err != nil {
		t.Fatalf("accept write: %v", err)
	}
	if err := dialStream.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatalf("set dial deadline: %v", err)
	}
	buf := make([]byte, 64)
	if n, err := dialStream.Read(buf); err == nil {
		t.Fatalf("dial read %d bytes over relay while direct required", n)
	}

	if _, err := dialStream.Write([]byte("from-dial")); err != nil {
		t.Fatalf("dial write: %v", err)
	}
	if err := acceptStream.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatalf("set accept deadline: %v", err)
	}
	if n, err := acceptStream.Read(buf); err == nil {
		t.Fatalf("accept read %d bytes over relay while direct required", n)
	}

	direct := carrier.NewMemoryPair(64)
	if err := dialSess.UseDirect(direct.B); err != nil {
		t.Fatalf("dial UseDirect: %v", err)
	}
	if err := acceptSess.UseDirect(direct.A); err != nil {
		t.Fatalf("accept UseDirect: %v", err)
	}
	_ = dialStream.SetReadDeadline(time.Now().Add(3 * time.Second))
	_ = acceptStream.SetReadDeadline(time.Now().Add(3 * time.Second))

	marker := []byte("after-direct")
	if _, err := dialStream.Write(marker); err != nil {
		t.Fatalf("dial write after direct: %v", err)
	}
	var got []byte
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n, err := acceptStream.Read(buf)
		if n > 0 {
			got = append(got, buf[:n]...)
		}
		if bytes.Contains(got, marker) {
			break
		}
		if err != nil {
			break
		}
	}
	if !bytes.Contains(got, marker) {
		t.Fatalf("after-direct data = %q, want marker %q", got, marker)
	}
}
