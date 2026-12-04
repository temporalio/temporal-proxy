// Package connect manages a pool of reusable gRPC client connections keyed by a
// caller-supplied logical key, distinct from the dial target. Use NewPool to
// create a Pool, Set to register a connection for a key, Conn to retrieve it,
// ConnOrCreate to retrieve or create one on first use, Scoped to confine one
// owner's keys from another's, Transient for per-request targets whose idle
// connections are closed, and Close to shut every connection down exactly once.
//
// Conn wraps that pool as a [grpc.ClientConnInterface] whose dial target is
// chosen per call by a Resolver: StaticResolver for a fixed upstream, or a
// caller-supplied dynamic Resolver that varies the target with the request.
// NewLeasedConn pairs a dynamic Resolver with Transient, holding a lease on the
// connection for as long as each call or stream is open.
//
// Creating a connection does not open one, since gRPC connects on demand. Use
// WaitReady to open a fixed-target Conn (or several at once) before serving
// traffic, so an unreachable target is reported up front rather than as a
// request error later.
package connect
