package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/shynome/websocket"

	"remoon.net/well-net/carrier"
	"remoon.net/well-net/tunnel"
)

// WhipSubprotocol is the WebSocket subprotocol requested for the friend whip
// connection.
const WhipSubprotocol = "wellnet-v1"

// StatusError reports a non-101 HTTP response from the linker.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("relay: linker returned %d %s", e.Code, strings.TrimSpace(e.Message))
}

// DialWhip opens a friend whip WebSocket through salt-linker and returns it as
// a tunnel carrier.
func DialWhip(ctx context.Context, whipURL string) (carrier.Carrier, error) {
	conn, resp, err := websocket.Dial(ctx, whipURL, &websocket.DialOptions{
		Subprotocols: []string{WhipSubprotocol},
	})
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			return nil, &StatusError{Code: resp.StatusCode, Message: string(body)}
		}
		return nil, fmt.Errorf("relay: dial whip: %w", err)
	}
	return carrier.NewWSCarrier(conn), nil
}

// DialFailover tries the ordered whip URLs and returns the first tunnel session
// that completes the Noise handshake. Dial errors, linker status errors, and
// handshake failures move to the next URL.
func DialFailover(ctx context.Context, whipURLs []string, cfg tunnel.DialConfig) (*tunnel.Session, error) {
	if len(whipURLs) == 0 {
		return nil, errors.New("relay: no whip urls")
	}
	var errs []error
	for _, whipURL := range whipURLs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		c, err := DialWhip(ctx, whipURL)
		if err != nil {
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				break
			}
			errs = append(errs, fmt.Errorf("%s: %w", whipURL, err))
			continue
		}
		sess, err := tunnel.Dial(ctx, c, cfg)
		if err != nil {
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				break
			}
			errs = append(errs, fmt.Errorf("%s: %w", whipURL, err))
			continue
		}
		return sess, nil
	}
	return nil, errors.Join(errs...)
}
