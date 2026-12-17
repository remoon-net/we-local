// Package gateway provides HTTP access over well-net tunnel sessions.
//
// A logical host has the form <service>.<friend>.<domain> (default
// well.localhost). Client opens one yamux stream per HTTP request, while Host
// accepts streams from a session and dispatches by service name.
package gateway
