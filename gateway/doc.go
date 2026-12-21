// Package gateway provides HTTP access over well-net tunnel sessions.
//
// A logical host has the form <service>.<friend>.<domain> (default
// we.localhost). Node unifies both directions: outbound fetches open one
// yamux stream per HTTP request, while ServeSession accepts streams from a
// friend session and dispatches by service name.
package gateway
