// Package relay connects tunnel sessions to salt-linker: the device side keeps
// a long-lived /api/salt/link WebSocket and serves friend whip upgrades over
// it, while the friend side dials /api/salt/whip. It also carries the WebRTC
// signaling/upgrade on top of a relay-backed session.
package relay
