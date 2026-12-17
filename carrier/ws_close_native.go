//go:build !js

package carrier

import "github.com/shynome/websocket"

func closeWS(conn *websocket.Conn) error {
	return conn.CloseNow()
}
