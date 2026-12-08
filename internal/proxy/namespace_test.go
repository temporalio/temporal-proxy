package proxy_test

import (
	"context"

	"go.temporal.io/proxy/internal/namespace"
)

// withIdentity returns ctx carrying the identity the router would bind for a
// request naming local, sent to its upstream as wire and bound to label.
func withIdentity(ctx context.Context, local, wire, label string) context.Context {
	return namespace.With(ctx, &namespace.Identity{Upstream: "u", Local: local, Wire: wire, Label: label})
}
