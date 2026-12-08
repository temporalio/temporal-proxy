package namespace_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/namespace"
)

// TestIndexResolve pins how a name an HTTP caller sends becomes an Identity.
// Ignoring routing fails "routed elsewhere"; skipping the round trip check
// fails "override shadows suffix"; trying only wire names fails "label name";
// comparing upstreams as well as Local and Label fails "two upstreams
// serve, agree"; counting a name as a literal
// local name on the default upstream fails "default route, wire name";
// dropping literal names an explicit rule routes fails "explicit rule
// collision"; inverting only through Rules.Local fails "override claims suffix
// name".
func TestIndexResolve(t *testing.T) {
	t.Parallel()

	acct := mustRules(t, "", ".acct")
	old := mustRules(t, "", ".old")
	newer := mustRules(t, "", ".new")
	shadowed, err := namespace.NewRules("", ".acct", []namespace.Override{{Local: "orders", Remote: "legacy.acct"}})
	require.NoError(t, err)
	claims, err := namespace.NewRules("", "", []namespace.Override{{Local: "other", Remote: "orders.acct"}})
	require.NoError(t, err)
	a8x72 := mustRules(t, "", ".a8x72")
	claimsSuffix, err := namespace.NewRules("", ".acct", []namespace.Override{{Local: "a", Remote: "x.acct"}})
	require.NoError(t, err)

	migration := []namespace.Binding{
		{Upstream: "cloud", Wire: acct, Label: acct},
		{Upstream: "old", Wire: old, Label: old},
		{Upstream: "new", Wire: newer, Label: old},
	}
	migrationRoute := explicitRoute(map[string]string{"orders": "cloud", "ns1": "new", "legacy": "old"})

	tests := []struct {
		name     string
		bindings []namespace.Binding
		route    namespace.Route
		sent     string
		want     namespace.Identity
		wantErr  error
	}{
		{
			name:     "local name",
			bindings: migration,
			route:    migrationRoute,
			sent:     "orders",
			want:     namespace.Identity{Upstream: "cloud", Local: "orders", Wire: "orders.acct", Label: "orders.acct"},
		},
		{
			name:     "wire name",
			bindings: migration,
			route:    migrationRoute,
			sent:     "orders.acct",
			want:     namespace.Identity{Upstream: "cloud", Local: "orders", Wire: "orders.acct", Label: "orders.acct"},
		},
		{
			name:     "wire name with labels from another upstream",
			bindings: migration,
			route:    migrationRoute,
			sent:     "ns1.new",
			want:     namespace.Identity{Upstream: "new", Local: "ns1", Wire: "ns1.new", Label: "ns1.old"},
		},
		{
			name:     "label name",
			bindings: migration,
			route:    migrationRoute,
			sent:     "ns1.old",
			want:     namespace.Identity{Upstream: "new", Local: "ns1", Wire: "ns1.new", Label: "ns1.old"},
		},
		{
			name:     "routed elsewhere",
			bindings: migration,
			route:    migrationRoute,
			sent:     "orders.old",
			want:     passthrough("orders.old"),
		},
		{
			name:     "unrouted passes through",
			bindings: migration,
			route:    migrationRoute,
			sent:     "billing",
			want:     passthrough("billing"),
		},
		{
			name:     "override wire name",
			bindings: []namespace.Binding{{Upstream: "ov", Wire: shadowed, Label: shadowed}},
			route:    explicitRoute(map[string]string{"orders": "ov"}),
			sent:     "legacy.acct",
			want:     namespace.Identity{Upstream: "ov", Local: "orders", Wire: "legacy.acct", Label: "legacy.acct"},
		},
		{
			name:     "override shadows suffix",
			bindings: []namespace.Binding{{Upstream: "ov", Wire: shadowed, Label: shadowed}},
			route:    explicitRoute(map[string]string{"orders": "ov"}),
			sent:     "orders.acct",
			want:     passthrough("orders.acct"),
		},
		{
			name:     "override claims suffix name",
			bindings: []namespace.Binding{{Upstream: "cloud", Wire: claimsSuffix, Label: claimsSuffix}},
			route:    defaultRoute("cloud"),
			sent:     "x.acct",
			wantErr:  namespace.ErrAmbiguous,
		},
		{
			name:     "default route, wire name",
			bindings: []namespace.Binding{{Upstream: "workers", Wire: a8x72, Label: a8x72}},
			route:    defaultRoute("workers"),
			sent:     "ns1.a8x72",
			want:     namespace.Identity{Upstream: "workers", Local: "ns1", Wire: "ns1.a8x72", Label: "ns1.a8x72"},
		},
		{
			name:     "default route, local name",
			bindings: []namespace.Binding{{Upstream: "workers", Wire: a8x72, Label: a8x72}},
			route:    defaultRoute("workers"),
			sent:     "ns1",
			want:     namespace.Identity{Upstream: "workers", Local: "ns1", Wire: "ns1.a8x72", Label: "ns1.a8x72"},
		},
		{
			name:     "explicit rule collision",
			bindings: []namespace.Binding{{Upstream: "cloud", Wire: acct, Label: acct}, {Upstream: "plain"}},
			route:    explicitRoute(map[string]string{"x": "cloud", "x.acct": "plain"}),
			sent:     "x.acct",
			wantErr:  namespace.ErrAmbiguous,
		},
		{
			name:     "two upstreams serve, agree",
			bindings: []namespace.Binding{{Upstream: "c1", Wire: acct, Label: acct}, {Upstream: "c2", Wire: acct, Label: acct}},
			route:    anyRoute,
			sent:     "orders.acct",
			want:     namespace.Identity{Upstream: "c1", Local: "orders", Wire: "orders.acct", Label: "orders.acct"},
		},
		{
			name:     "two upstreams serve, disagree",
			bindings: []namespace.Binding{{Upstream: "c1", Wire: acct, Label: acct}, {Upstream: "c2", Wire: claims, Label: claims}},
			route:    anyRoute,
			sent:     "orders.acct",
			wantErr:  namespace.ErrAmbiguous,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			idx, err := namespace.NewIndex(tt.bindings, tt.route, nil)
			require.NoError(t, err)

			got, err := idx.Resolve(tt.sent)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.sent)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestNewIndexRejectsAmbiguousPolicyKey(t *testing.T) {
	t.Parallel()

	bindings := []namespace.Binding{{Upstream: "cloud", Wire: mustRules(t, "", ".acct"), Label: mustRules(t, "", ".acct")}, {Upstream: "plain"}}
	route := explicitRoute(map[string]string{"x": "cloud", "x.acct": "plain"})

	_, err := namespace.NewIndex(bindings, route, []string{"x"})
	require.ErrorIs(t, err, namespace.ErrAmbiguous)
	require.ErrorContains(t, err, "x.acct")

	idx, err := namespace.NewIndex(bindings, explicitRoute(map[string]string{"x": "cloud"}), []string{"x"})
	require.NoError(t, err)
	require.NotNil(t, idx)
}

// TestNewIndexRejectsOverrideClaimingSuffixName pins a policy key whose wire
// name an override on the same upstream also claims: the override sends local
// "a" as "x.acct", which is also what the suffix makes of "x". A caller sending
// "x.acct" could mean either, so startup must refuse rather than resolve it to
// "a" and apply the wrong key policy.
func TestNewIndexRejectsOverrideClaimingSuffixName(t *testing.T) {
	t.Parallel()

	rules, err := namespace.NewRules("", ".acct", []namespace.Override{{Local: "a", Remote: "x.acct"}})
	require.NoError(t, err)

	bindings := []namespace.Binding{{Upstream: "cloud", Wire: rules, Label: rules}}

	_, err = namespace.NewIndex(bindings, defaultRoute("cloud"), []string{"x"})
	require.ErrorIs(t, err, namespace.ErrAmbiguous)
	require.ErrorContains(t, err, "x.acct")
}

// explicitRoute routes each local name in routes by an explicit rule naming
// it, and leaves every other name unroutable.
func explicitRoute(routes map[string]string) namespace.Route {
	return func(local, upstream string) (bool, bool) {
		got, ok := routes[local]
		serves := ok && got == upstream

		return serves, serves
	}
}

// defaultRoute sends every name to upstream with no rule matching, as a
// default upstream does.
func defaultRoute(upstream string) namespace.Route {
	return func(_, got string) (bool, bool) { return got == upstream, false }
}

// anyRoute lets every upstream serve every name without naming it, as a
// metadata rule for each upstream would.
func anyRoute(string, string) (bool, bool) { return true, false }

// passthrough is the Identity of a name no upstream claims.
func passthrough(name string) namespace.Identity {
	return namespace.Identity{Local: name, Wire: name, Label: name}
}
