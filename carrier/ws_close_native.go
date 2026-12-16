//go:build !js

package carrier

import "github.com/coder/websocket"

func closeWS(conn *websocket.Conn) error {
	return conn.CloseNow()
}
