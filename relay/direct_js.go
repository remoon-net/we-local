//go:build js && wasm

package relay

import "github.com/pion/webrtc/v4"

func newPeerConnection(cfg DirectConfig) (*webrtc.PeerConnection, error) {
	api := webrtc.NewAPI()
	return api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers(cfg.STUN)})
}
