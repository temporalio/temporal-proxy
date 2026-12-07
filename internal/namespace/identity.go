package namespace

import "context"

type (
	// Identity is one request's namespace as one upstream knows it: the local
	// name the client sent, the wire name the upstream sees in bodies and in
	// temporal-namespace, and the label payloads are bound to. Label equals Wire
	// unless the upstream takes its binding labels from another upstream.
	Identity struct {
		Upstream string
		Local    string
		Wire     string
		Label    string
	}

	// Binding is one upstream's mapping for request names (Wire) and for
	// payload binding labels (Label). The zero value maps every name to itself.
	Binding struct {
		Upstream string
		Wire     Rules
		Label    Rules
	}

	// identityKey keys an Identity on a context. It is unexported so no other
	// package can collide with or forge the entry.
	identityKey struct{}
)

// With returns ctx carrying id. It travels as a context value rather than as
// metadata so a client cannot forge it and no upstream ever receives it.
func With(ctx context.Context, id *Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// From returns the Identity carried on ctx, or nil when the request names no
// namespace.
func From(ctx context.Context) *Identity {
	id, _ := ctx.Value(identityKey{}).(*Identity)
	return id
}

// Identify returns the Identity of local on b's upstream.
func (b *Binding) Identify(local string) Identity {
	return Identity{
		Upstream: b.Upstream,
		Local:    local,
		Wire:     b.Wire.Remote(local),
		Label:    b.Label.Remote(local),
	}
}
