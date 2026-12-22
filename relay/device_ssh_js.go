//go:build js && wasm

package relay

import (
	"context"
	"errors"
	"net/url"

	"remoon.net/we-local/carrier"
)

var errSSHUnsupported = errors.New("relay: ssh link is not supported in wasm")

func serveSSHDeviceOnce(ctx context.Context, u *url.URL, handler func(context.Context, carrier.Carrier), onConnected func()) error {
	return errSSHUnsupported
}
