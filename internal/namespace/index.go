package namespace

import (
	"errors"
	"fmt"
)

// ErrAmbiguous reports a name that resolves to more than one Identity.
var ErrAmbiguous = errors.New("namespace resolves to more than one identity")

type (
	// Route reports whether some request for a local namespace could reach
	// upstream, counting rules that also require metadata. named is true when
	// the rule a request carrying no metadata reaches routes to upstream and
	// names that exact namespace, rather than a glob or the default matching it.
	Route func(local, upstream string) (serves, named bool)

	// Index resolves a name an HTTP caller sends, which may be a local, wire, or
	// label name, to the Identity the gRPC path would have used. It is
	// read-only after construction and safe for concurrent use.
	Index struct {
		bindings []Binding
		route    Route
	}
)

// NewIndex returns the Index over bs, constrained by route. It resolves every
// name a caller could send for each of policyKeys (the key itself and its wire
// and label name on every upstream), and fails with ErrAmbiguous on the first
// that could mean two identities.
func NewIndex(bs []Binding, route Route, policyKeys []string) (*Index, error) {
	x := &Index{bindings: bs, route: route}

	for _, key := range policyKeys {
		names := []string{key}
		for i := range bs {
			names = append(names, bs[i].Wire.Remote(key), bs[i].Label.Remote(key))
		}

		for _, name := range names {
			if _, err := x.Resolve(name); err != nil {
				return nil, fmt.Errorf("encryption override %q: %w", key, err)
			}
		}
	}

	return x, nil
}

// Resolve returns the Identity sent names. A sent name is first read as the
// wire or label name of a local name on each upstream that serves that local
// name. It also counts as a local name in its own right when a routing rule
// names it exactly, or when no such reading exists, since a default upstream or
// a glob rule would otherwise claim every wire name too. Candidates that agree on Local and Label
// resolve; candidates that disagree fail with ErrAmbiguous. A name no upstream
// claims resolves to itself.
func (x *Index) Resolve(sent string) (Identity, error) {
	var inverted, literal, named []Identity
	for i := range x.bindings {
		b := &x.bindings[i]
		wire, label := invert(b.Wire, sent), invert(b.Label, sent)
		for _, local := range [...]string{wire[0], wire[1], label[0], label[1]} {
			if local == "" {
				continue
			}

			if ok, _ := x.route(local, b.Upstream); ok {
				inverted = append(inverted, b.Identify(local))
			}
		}

		if ok, byName := x.route(sent, b.Upstream); ok {
			literal = append(literal, b.Identify(sent))
			if byName {
				named = append(named, b.Identify(sent))
			}
		}
	}

	found := literal
	if len(inverted) > 0 {
		found = append(inverted, named...)
	}

	if len(found) == 0 {
		return Identity{Local: sent, Wire: sent, Label: sent}, nil
	}

	first := found[0]
	for _, id := range found[1:] {
		if id.Local != first.Local || id.Label != first.Label {
			return Identity{}, fmt.Errorf(
				"%w: %q is local namespace %q (label %q) on upstream %q and %q (label %q) on upstream %q",
				ErrAmbiguous, sent, first.Local, first.Label, first.Upstream, id.Local, id.Label, id.Upstream,
			)
		}
	}

	return first, nil
}

// invert returns the local names r maps to remote: the one an override names
// and the one stripping the prefix and suffix gives, since an override can
// claim a name the suffix also makes from another local name. Each counts only
// when it maps back to remote, and a name r leaves unchanged is not a wire
// name; either slot is "" when it does not count.
func invert(r Rules, remote string) [2]string {
	locals := [2]string{r.Local(remote), r.strip(remote)}
	if locals[1] == locals[0] {
		locals[1] = ""
	}

	for i, local := range locals {
		if local == remote || r.Remote(local) != remote {
			locals[i] = ""
		}
	}

	return locals
}
