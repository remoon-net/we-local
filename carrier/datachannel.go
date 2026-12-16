package carrier

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/pion/webrtc/v4"
)

// ErrDataChannelClosed is returned when the DataChannel has been closed.
var ErrDataChannelClosed = errors.New("carrier: datachannel closed")

// DataChannelCarrier adapts a WebRTC DataChannel to the Carrier interface.
// The DataChannel is created unreliable/unordered; KCP restores reliability
// and ordering above it.
type DataChannelCarrier struct {
	dc *webrtc.DataChannel

	in        chan []byte
	opened    chan struct{}
	done      chan struct{}
	openOnce  sync.Once
	closeOnce sync.Once
	writeMu   sync.Mutex
}

// NewDataChannelCarrier wraps dc and installs the open/message/close handlers.
func NewDataChannelCarrier(dc *webrtc.DataChannel) *DataChannelCarrier {
	c := &DataChannelCarrier{
		dc:     dc,
		in:     make(chan []byte, 128),
		opened: make(chan struct{}),
		done:   make(chan struct{}),
	}
	if dc.ReadyState() == webrtc.DataChannelStateOpen {
		c.openOnce.Do(func() { close(c.opened) })
	}
	dc.OnOpen(func() {
		c.openOnce.Do(func() { close(c.opened) })
	})
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		cp := append([]byte(nil), msg.Data...)
		select {
		case c.in <- cp:
		case <-c.done:
		}
	})
	dc.OnClose(func() {
		c.closeChannels()
	})
	return c
}

// Opened is closed once the DataChannel is open for traffic.
func (c *DataChannelCarrier) Opened() <-chan struct{} { return c.opened }

// Done is closed once the DataChannel is closed.
func (c *DataChannelCarrier) Done() <-chan struct{} { return c.done }

func (c *DataChannelCarrier) ReadFrame(ctx context.Context) ([]byte, error) {
	select {
	case <-c.done:
		return nil, ErrDataChannelClosed
	default:
	}
	select {
	case <-c.done:
		return nil, ErrDataChannelClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case frame := <-c.in:
		return frame, nil
	}
}

func (c *DataChannelCarrier) WriteFrame(ctx context.Context, frame []byte) error {
	select {
	case <-c.done:
		return ErrDataChannelClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.dc.Send(frame); err != nil {
		return fmt.Errorf("carrier: datachannel send: %w", err)
	}
	return nil
}

func (c *DataChannelCarrier) Close() error {
	c.closeChannels()
	return c.dc.Close()
}

func (c *DataChannelCarrier) closeChannels() {
	c.closeOnce.Do(func() { close(c.done) })
}

var _ Carrier = (*DataChannelCarrier)(nil)
