package carrier

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shynome/websocket"
)

func newWSPair(t *testing.T) (*WSCarrier, *WSCarrier) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		accepted <- conn
	}))
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientConn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	var serverConn *websocket.Conn
	select {
	case serverConn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not accept websocket")
	}

	client := NewWSCarrier(clientConn)
	server := NewWSCarrier(serverConn)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func TestWSCarrierBinaryRoundTrip(t *testing.T) {
	client, server := newWSPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	frames := [][]byte{[]byte("first"), []byte("second"), bytes.Repeat([]byte("x"), 4096)}
	for _, frame := range frames {
		if err := client.WriteFrame(ctx, frame); err != nil {
			t.Fatalf("write frame: %v", err)
		}
		got, err := server.ReadFrame(ctx)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if !bytes.Equal(got, frame) {
			t.Fatalf("frame mismatch: got %d bytes, want %d", len(got), len(frame))
		}
	}

	if err := server.WriteFrame(ctx, []byte("reply")); err != nil {
		t.Fatalf("write reply: %v", err)
	}
	got, err := client.ReadFrame(ctx)
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if string(got) != "reply" {
		t.Fatalf("reply = %q, want reply", got)
	}
}

func TestWSCarrierTextFrames(t *testing.T) {
	client, server := newWSPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.WriteTextFrame(ctx, []byte(`{"v":1,"d":"abc"}`)); err != nil {
		t.Fatalf("write text frame: %v", err)
	}
	data, text, err := server.ReadFrames(ctx)
	if err != nil {
		t.Fatalf("read frames: %v", err)
	}
	if !text {
		t.Fatal("expected a text frame")
	}
	if string(data) != `{"v":1,"d":"abc"}` {
		t.Fatalf("text frame = %q", data)
	}

	if err := client.WriteFrame(ctx, []byte("binary")); err != nil {
		t.Fatalf("write binary frame: %v", err)
	}
	data, text, err = server.ReadFrames(ctx)
	if err != nil {
		t.Fatalf("read frames: %v", err)
	}
	if text {
		t.Fatal("expected a binary frame")
	}
	if string(data) != "binary" {
		t.Fatalf("binary frame = %q", data)
	}
}

func TestWSCarrierReadFrameRejectsText(t *testing.T) {
	client, server := newWSPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.WriteTextFrame(ctx, []byte("text")); err != nil {
		t.Fatalf("write text frame: %v", err)
	}
	if _, err := server.ReadFrame(ctx); err == nil {
		t.Fatal("ReadFrame accepted a text frame")
	}
}

func TestWSCarrierCloseUnblocksRead(t *testing.T) {
	client, server := newWSPair(t)
	done := make(chan error, 1)
	go func() {
		_, err := server.ReadFrame(context.Background())
		done <- err
	}()

	select {
	case err := <-done:
		t.Fatalf("read returned early: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	_ = client.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("read after close returned nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read stayed blocked after close")
	}
}

func TestWSCarrierReadContextCancel(t *testing.T) {
	client, server := newWSPair(t)
	_ = client
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := server.ReadFrame(ctx); err == nil {
		t.Fatal("read with canceled context returned nil")
	}
}
