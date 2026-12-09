package namespace

import (
	"errors"
	"fmt"
	"strings"
)

// ErrDuplicate reports two overrides that share a local or a remote name.
var ErrDuplicate = errors.New("namespace mapped more than once")

type (
	// Override is one explicit local/remote pair that takes precedence over the
	// prefix and suffix.
	Override struct {
		Local  string
		Remote string
	}

	// Rules is a compiled, immutable local/remote mapping. The zero value maps
	// every name to itself. Safe for concurrent use.
	Rules struct {
		prefix   string
		suffix   string
		toRemote map[string]string
		toLocal  map[string]string
	}
)

// NewRules compiles the mapping that wraps a local name in prefix and suffix,
// with overrides taking precedence. It fails with ErrDuplicate when overrides
// repeat a name.
func NewRules(prefix, suffix string, overrides []Override) (Rules, error) {
	r := Rules{prefix: prefix, suffix: suffix}
	if len(overrides) == 0 {
		return r, nil
	}

	r.toRemote = make(map[string]string, len(overrides))
	r.toLocal = make(map[string]string, len(overrides))

	for _, o := range overrides {
		if _, ok := r.toRemote[o.Local]; ok {
			return Rules{}, fmt.Errorf("%w: local %q", ErrDuplicate, o.Local)
		}

		if _, ok := r.toLocal[o.Remote]; ok {
			return Rules{}, fmt.Errorf("%w: remote %q", ErrDuplicate, o.Remote)
		}

		r.toRemote[o.Local] = o.Remote
		r.toLocal[o.Remote] = o.Local
	}

	return r, nil
}

// Remote returns the remote name for local: its override if one matches,
// otherwise local wrapped in the prefix and suffix.
func (r Rules) Remote(local string) string {
	if remote, ok := r.toRemote[local]; ok {
		return remote
	}

	return r.prefix + local + r.suffix
}

// Local returns the local name for remote: its override if one matches,
// otherwise remote with the prefix and suffix removed.
func (r Rules) Local(remote string) string {
	if local, ok := r.toLocal[remote]; ok {
		return local
	}

	return r.strip(remote)
}

// Configured reports whether the rules change any name. When false, Remote and
// Local are the identity, so callers can skip translation entirely.
func (r Rules) Configured() bool {
	return r.prefix != "" || r.suffix != "" || len(r.toRemote) > 0
}

// strip returns remote with the prefix and suffix removed, ignoring overrides.
func (r Rules) strip(remote string) string {
	return strings.TrimPrefix(strings.TrimSuffix(remote, r.suffix), r.prefix)
}
