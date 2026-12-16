package tunnel

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/hashicorp/yamux"
)

const controlStreamTimeout = 10 * time.Second

func newMux(conn net.Conn, initiator bool, sc SessionConfig) (*yamux.Session, error) {
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	cfg.EnableKeepAlive = true
	cfg.KeepAliveInterval = sc.KeepAliveInterval
	cfg.ConnectionWriteTimeout = sc.KeepAliveTimeout
	if initiator {
		return yamux.Client(conn, cfg)
	}
	return yamux.Server(conn, cfg)
}

// openStream opens a yamux stream, honoring ctx even though OpenStream cannot.
func openStream(ctx context.Context, mux *yamux.Session) (net.Conn, error) {
	type opened struct {
		stream *yamux.Stream
		err    error
	}
	ch := make(chan opened, 1)
	go func() {
		stream, err := mux.OpenStream()
		ch <- opened{stream: stream, err: err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return r.stream, nil
	case <-ctx.Done():
		go func() {
			r := <-ch
			if r.stream != nil {
				_ = r.stream.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

// acceptStream accepts a yamux stream, honoring ctx.
func acceptStream(ctx context.Context, mux *yamux.Session) (net.Conn, error) {
	return mux.AcceptStreamWithContext(ctx)
}
