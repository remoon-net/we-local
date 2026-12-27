// Package gateway provides HTTP access over we-local tunnel sessions.
//
// A logical host has the form <service>.<friend>.<domain> or <friend>.<domain>
// (implicit service "@"; default domain we.localhost). Node unifies both
// directions: outbound fetches open one smux stream per HTTP request, while
// ServeSession accepts streams from a friend session and dispatches by service
// name.
package gateway
