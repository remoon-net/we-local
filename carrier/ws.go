package carrier

import (
	"context"
	"fmt"
	"sync"

	"github.com/shynome/websocket"
)

const maxWSFrameSize = 64 << 10

// WSCarrier wraps a WebSocket connection as a Carrier. Binary frames carry
// sealed data records; text frames carry sealed control records.
type WSCarrier struct {
	conn      *websocket.Conn
	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

// NewWSCarrier wraps conn. The WebSocket read limit is raised to 64 KiB so
// SDP-sized control frames and KCP packets fit.
func NewWSCarrier(conn *websocket.Conn) *WSCarrier {
	conn.SetReadLimit(maxWSFrameSize)
	return &WSCarrier{conn: conn}
}

func (c *WSCarrier) ReadFrame(ctx context.Context) ([]byte, error) {
	typ, data, err := c.conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageBinary {
		return nil, fmt.Errorf("carrier: expected binary frame, got %v", typ)
	}
	return data, nil
}

func (c *WSCarrier) ReadFrames(ctx context.Context) ([]byte, bool, error) {
	typ, data, err := c.conn.Read(ctx)
	if err != nil {
		return nil, false, err
	}
	switch typ {
	case websocket.MessageBinary:
		return data, false, nil
	case websocket.MessageText:
		return data, true, nil
	default:
		return nil, false, fmt.Errorf("carrier: unknown websocket frame type %v", typ)
	}
}

func (c *WSCarrier) WriteFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.Write(ctx, websocket.MessageBinary, frame)
}

func (c *WSCarrier) WriteTextFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.Write(ctx, websocket.MessageText, frame)
}

func (c *WSCarrier) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = closeWS(c.conn)
	})
	return c.closeErr
}

var (
	_ Carrier          = (*WSCarrier)(nil)
	_ FrameCarrier     = (*WSCarrier)(nil)
	_ TextFrameCarrier = (*WSCarrier)(nil)
)
