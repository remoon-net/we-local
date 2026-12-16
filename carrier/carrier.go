package carrier

import (
	"context"
	"errors"
)

// ErrClosed is returned when operating on a closed carrier.
var ErrClosed = errors.New("carrier: closed")

// Carrier is a frame-level pipe between two peers: each WriteFrame is
// delivered to the other side as exactly one ReadFrame. The WebRTC direct
// carrier may deliver frames out of order; ordering and reliability are
// restored by the KCP layer above.
type Carrier interface {
	ReadFrame(ctx context.Context) ([]byte, error)
	WriteFrame(ctx context.Context, frame []byte) error
	Close() error
}

// FrameCarrier is implemented by carriers that distinguish text frames from
// binary frames. The WS relay uses text frames for sealed control records and
// binary frames for sealed KCP packets.
type FrameCarrier interface {
	ReadFrames(ctx context.Context) (frame []byte, text bool, err error)
}

// TextFrameCarrier is implemented by carriers that can write text frames.
type TextFrameCarrier interface {
	WriteTextFrame(ctx context.Context, frame []byte) error
}
