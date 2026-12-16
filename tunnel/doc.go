// Package tunnel implements the peer-to-peer session core: Noise IK handshake,
// AEAD record sealing for the relay carrier, KCP in message mode, and yamux
// multiplexing on top, plus the UseDirect switch that migrates the KCP output
// from the WS relay to a WebRTC DataChannel without dropping bytes.
//
// This package is pure Go: it must not import network, filesystem or
// PocketBase packages so it stays compilable to js/wasm and trivially testable
// with in-memory carriers.
package tunnel
