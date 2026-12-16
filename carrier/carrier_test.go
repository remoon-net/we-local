package carrier

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryPairBidirectional(t *testing.T) {
	p := NewMemoryPair(4)
	ctx := context.Background()

	aFrames := [][]byte{[]byte("one"), []byte("two"), []byte("three")}
	for _, f := range aFrames {
		if err := p.A.WriteFrame(ctx, f); err != nil {
			t.Fatalf("A write: %v", err)
		}
	}
	for _, want := range aFrames {
		got, err := p.B.ReadFrame(ctx)
		if err != nil {
			t.Fatalf("B read: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("B read = %q, want %q", got, want)
		}
	}

	if err := p.B.WriteFrame(ctx, []byte("back")); err != nil {
		t.Fatalf("B write: %v", err)
	}
	got, err := p.A.ReadFrame(ctx)
	if err != nil {
		t.Fatalf("A read: %v", err)
	}
	if string(got) != "back" {
		t.Fatalf("A read = %q, want %q", got, "back")
	}
}

func TestMemoryCarrierCopiesFrame(t *testing.T) {
	p := NewMemoryPair(1)
	ctx := context.Background()

	buf := []byte("hello")
	if err := p.A.WriteFrame(ctx, buf); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf[0] = 'X'
	got, err := p.B.ReadFrame(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("read = %q, want %q", got, "hello")
	}
}

func TestMemoryCarrierCloseUnblocksRead(t *testing.T) {
	p := NewMemoryPair(1)
	done := make(chan error, 1)
	go func() {
		_, err := p.B.ReadFrame(context.Background())
		done <- err
	}()

	select {
	case err := <-done:
		t.Fatalf("read returned early: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	if err := p.A.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("read err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read stayed blocked after close")
	}
}

func TestMemoryCarrierCloseUnblocksWrite(t *testing.T) {
	p := NewMemoryPair(1)
	ctx := context.Background()

	if err := p.A.WriteFrame(ctx, []byte("full")); err != nil {
		t.Fatalf("first write: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- p.A.WriteFrame(ctx, []byte("blocked"))
	}()

	select {
	case err := <-done:
		t.Fatalf("write returned early: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	if err := p.B.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("write err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("write stayed blocked after close")
	}
}

func TestMemoryCarrierContextCancel(t *testing.T) {
	p := NewMemoryPair(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := p.A.ReadFrame(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("read err = %v, want context.Canceled", err)
	}
	if err := p.A.WriteFrame(ctx, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("write err = %v, want context.Canceled", err)
	}
}

func TestMemoryCarrierClosedOperations(t *testing.T) {
	p := NewMemoryPair(1)
	_ = p.A.Close()
	_ = p.A.Close()

	if _, err := p.A.ReadFrame(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after close = %v, want ErrClosed", err)
	}
	if err := p.B.WriteFrame(context.Background(), []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close = %v, want ErrClosed", err)
	}
}

func TestMemoryCarrierBytesWritten(t *testing.T) {
	p := NewMemoryPair(2)
	ctx := context.Background()

	_ = p.A.WriteFrame(ctx, []byte("12345"))
	_ = p.A.WriteFrame(ctx, []byte("678"))
	if got := p.A.BytesWritten(); got != 8 {
		t.Fatalf("A bytes written = %d, want 8", got)
	}
	if got := p.B.BytesWritten(); got != 0 {
		t.Fatalf("B bytes written = %d, want 0", got)
	}
}
