package router

import (
	"slices"

	"go.temporal.io/proxy/pkg/match"
)

const (
	// OutcomeMatch means a rule matched the request.
	OutcomeMatch Outcome = iota
	// OutcomeDefault means the request fell through to the default upstream.
	OutcomeDefault
	// OutcomeSystem means a no-namespace request went to the system upstream.
	OutcomeSystem
	// OutcomeUnroutable means no upstream was selected (result "").
	OutcomeUnroutable
)

type (
	// Mux selects the upstream that serves a request by matching it against an
	// ordered list of rules. It holds upstream names only, not connections, so
	// callers map the name Switch returns to a stream handler. A Mux is read-only
	// after construction and safe for concurrent use.
	Mux struct {
		def   string
		sys   string
		rules []Rule
	}

	// Outcome describes why Switch chose (or failed to choose) an upstream.
	Outcome byte

	// Rule routes every request it matches to a named upstream. A request
	// matches when the rule's namespace matcher accepts the request namespace
	// and, for every constrained metadata key, at least one of the request's
	// values for that key is accepted. Metadata keys are compared as stored, so
	// the rule builder is responsible for canonicalizing them (gRPC lowercases
	// metadata keys). Construct rules with MuxFor.
	Rule struct {
		upstream string
		ns       match.Matcher
		meta     map[string]match.Matcher
	}
)

// New returns a Mux that evaluates rules in order. defUpstream is returned when
// no rule matches; sysUpstream, when non-empty, serves a request that carries
// no namespace and matches no rule. Either name may be empty, in which case
// Switch can return "" to signal that the request is unroutable.
func New(defUpstream, sysUpstream string, rules ...Rule) *Mux {
	return &Mux{
		def:   defUpstream,
		sys:   sysUpstream,
		rules: slices.Clone(rules),
	}
}

// Switch returns the upstream that serves a request with the given namespace and
// metadata, and the Outcome describing why it was chosen. Rules are evaluated in
// order and the first match wins. With no matching rule, a request with no
// namespace goes to the system upstream if configured, and every other request
// goes to the default upstream. An empty result (the selected upstream is unset)
// is reported as OutcomeUnroutable and the caller treats the request as
// unroutable.
func (m *Mux) Switch(ns string, md map[string][]string) (string, Outcome) {
	for _, rule := range m.rules {
		if rule.matches(ns, md) {
			return rule.upstream, outcomeFor(rule.upstream, OutcomeMatch)
		}
	}

	if ns == "" && m.sys != "" {
		return m.sys, outcomeFor(m.sys, OutcomeSystem)
	}

	return m.def, outcomeFor(m.def, OutcomeDefault)
}

// Serves reports whether some request naming ns could route to upstream, for
// callers that know only a namespace. A rule matching ns that also constrains
// metadata serves ns when the request carries that metadata, so its upstream
// counts alongside the one a request without metadata reaches. named is true
// when the rule a request without metadata reaches routes to upstream and its
// namespace pattern is ns itself rather than a glob or the default. The system
// upstream is never chosen, since ns names a namespace.
func (m *Mux) Serves(ns, upstream string) (serves, named bool) {
	if upstream == "" {
		return false, false
	}

	for _, rule := range m.rules {
		if !rule.ns.Match(ns) {
			continue
		}

		if len(rule.meta) > 0 {
			serves = serves || rule.upstream == upstream
			continue
		}

		if rule.upstream == upstream {
			return true, rule.ns.IsLiteral()
		}

		return serves, false
	}

	return serves || m.def == upstream, false
}

// matches reports whether the rule accepts a request with the given namespace
// and metadata: the namespace must match and, for every metadata key the rule
// constrains, at least one of the request's values for that key must match.
func (r *Rule) matches(ns string, md map[string][]string) bool {
	if !r.ns.Match(ns) {
		return false
	}

	for key, matcher := range r.meta {
		if !slices.ContainsFunc(md[key], matcher.Match) {
			return false
		}
	}

	return true
}

// String returns the metric label value for the outcome.
func (o Outcome) String() string {
	switch o {
	case OutcomeMatch:
		return "match"
	case OutcomeDefault:
		return "default"
	case OutcomeSystem:
		return "system"
	default:
		return "unroutable"
	}
}

// outcomeFor collapses an empty upstream name to OutcomeUnroutable, preserving
// the invariant that a "" result is always unroutable regardless of which path
// produced it.
func outcomeFor(name string, o Outcome) Outcome {
	if name == "" {
		return OutcomeUnroutable
	}

	return o
}
