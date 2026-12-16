//go:build !js

package relay

import "github.com/pion/webrtc/v4"

func newPeerConnection(cfg DirectConfig) (*webrtc.PeerConnection, error) {
	if cfg.IncludeLoopback {
		var se webrtc.SettingEngine
		se.SetIncludeLoopbackCandidate(true)
		api := webrtc.NewAPI(webrtc.WithSettingEngine(se))
		return api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers(cfg.STUN)})
	}
	api := webrtc.NewAPI()
	return api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers(cfg.STUN)})
}
