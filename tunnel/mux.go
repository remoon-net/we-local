package tunnel

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/xtaci/smux"
)

const controlStreamTimeout = 10 * time.Second

func newMux(conn net.Conn, initiator bool) (*smux.Session, error) {
	cfg := smux.DefaultConfig()
	// Keepalive is carried as ping/pong messages on the tunnel control stream
	// so both sides can use different SessionConfig values safely.
	cfg.KeepAliveDisabled = true
	if initiator {
		return smux.Client(conn, cfg)
	}
	return smux.Server(conn, cfg)
}

// openStream opens a smux stream, honoring ctx while smux.OpenStream itself
// cannot be canceled.
func openStream(ctx context.Context, mux *smux.Session) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type opened struct {
		stream *smux.Stream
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

// acceptStream accepts a smux stream, honoring ctx.
func acceptStream(ctx context.Context, mux *smux.Session) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := mux.SetDeadline(deadline); err == nil {
			defer func() { _ = mux.SetDeadline(time.Time{}) }()
		}
	}
	if ctx.Done() == nil {
		return mux.AcceptStream()
	}
	type accepted struct {
		stream *smux.Stream
		err    error
	}
	ch := make(chan accepted, 1)
	go func() {
		stream, err := mux.AcceptStream()
		ch <- accepted{stream: stream, err: err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(r.err, smux.ErrTimeout) {
				if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
					return nil, context.DeadlineExceeded
				}
			}
			return nil, r.err
		}
		return r.stream, nil
	case <-ctx.Done():
		_ = mux.SetDeadline(time.Now())
		r := <-ch
		if r.stream != nil {
			_ = r.stream.Close()
		}
		_ = mux.SetDeadline(time.Time{})
		return nil, ctx.Err()
	}
}
