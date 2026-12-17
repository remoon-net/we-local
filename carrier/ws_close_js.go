//go:build js && wasm

package carrier

import "github.com/shynome/websocket"

// CloseNow on wasm performs the close handshake and waits for the browser's
// close event. Run it in the background so session teardown never blocks on
// the event loop.
func closeWS(conn *websocket.Conn) error {
	go func() {
		_ = conn.CloseNow()
	}()
	return nil
}
