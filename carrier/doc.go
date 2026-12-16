// Package carrier defines the frame-level transport abstraction between two
// peers and provides in-memory / WebSocket / DataChannel implementations.
//
// A Carrier is a connection-agnostic pipe that delivers whole frames in order.
// The WebRTC direct carrier is ordered=false but the KCP layer on top restores
// ordering and reliability, so the Carrier contract itself only requires that
// a written frame is eventually delivered as one frame.
package carrier
