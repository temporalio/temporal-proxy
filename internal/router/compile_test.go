package router_test

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/router"
)

func TestMuxFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		routing config.Routing
		ns      string
		md      map[string][]string
		want    string
		outcome router.Outcome
	}{
		{
			name: "namespace glob matches",
			routing: config.Routing{
				DefaultUpstream: "fallback",
				Rules: []config.RoutingRule{
					{Upstream: "prod", Match: config.RoutingMatch{Namespace: "prod-*"}},
				},
			},
			ns:      "prod-1",
			want:    "prod",
			outcome: router.OutcomeMatch,
		},
		{
			name: "no rule falls through to default",
			routing: config.Routing{
				DefaultUpstream: "fallback",
				Rules: []config.RoutingRule{
					{Upstream: "prod", Match: config.RoutingMatch{Namespace: "prod-*"}},
				},
			},
			ns:      "staging-1",
			want:    "fallback",
			outcome: router.OutcomeDefault,
		},
		{
			name: "empty namespace goes to the system upstream",
			routing: config.Routing{
				DefaultUpstream: "fallback",
				SystemUpstream:  "sys",
			},
			ns:      "",
			want:    "sys",
			outcome: router.OutcomeSystem,
		},
		{
			name: "empty rule namespace matches everything",
			routing: config.Routing{
				Rules: []config.RoutingRule{
					{Upstream: "gold", Match: config.RoutingMatch{Metadata: map[string]string{"x-tier": "gold"}}},
				},
			},
			ns:      "anything",
			md:      map[string][]string{"x-tier": {"gold"}},
			want:    "gold",
			outcome: router.OutcomeMatch,
		},
		{
			name: "metadata key is lowercased to match canonical gRPC metadata",
			routing: config.Routing{
				Rules: []config.RoutingRule{
					{Upstream: "gold", Match: config.RoutingMatch{
						Namespace: "*",
						Metadata:  map[string]string{"X-Tier": "gold"},
					}},
				},
			},
			ns:      "anything",
			md:      map[string][]string{"x-tier": {"gold"}},
			want:    "gold",
			outcome: router.OutcomeMatch,
		},
		{
			name: "no rule and no default is unroutable",
			routing: config.Routing{
				Rules: []config.RoutingRule{
					{Upstream: "prod", Match: config.RoutingMatch{Namespace: "prod-*"}},
				},
			},
			ns:      "staging-1",
			want:    "",
			outcome: router.OutcomeUnroutable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mux := router.MuxFor(prepared(t, tt.routing))

			got, outcome := mux.Switch(tt.ns, tt.md)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.outcome, outcome)
		})
	}
}

// TestMuxForServes pins Serves on rules compiled from config. A rule that
// omits its namespace matches every name, so its upstream serves every name;
// compiling an omitted namespace to the empty literal instead fails the
// "metadata-only rule" row, and treating glob patterns as naming a namespace
// fails the "glob rule" row.
func TestMuxForServes(t *testing.T) {
	t.Parallel()

	mux := router.MuxFor(prepared(t, config.Routing{
		DefaultUpstream: "primary",
		Rules: []config.RoutingRule{
			{Upstream: "orders-up", Match: config.RoutingMatch{Namespace: "orders"}},
			{Upstream: "prod", Match: config.RoutingMatch{Namespace: "prod-*"}},
			{Upstream: "dc-b", Match: config.RoutingMatch{Metadata: map[string]string{"x-dc": "b"}}},
		},
	}))

	tests := []struct {
		name       string
		ns         string
		upstream   string
		wantServes bool
		wantNamed  bool
	}{
		{name: "literal rule", ns: "orders", upstream: "orders-up", wantServes: true, wantNamed: true},
		{name: "glob rule", ns: "prod-1", upstream: "prod", wantServes: true},
		{name: "metadata-only rule", ns: "billing", upstream: "dc-b", wantServes: true},
		{name: "default past metadata-only rule", ns: "billing", upstream: "primary", wantServes: true},
		{name: "unreachable upstream", ns: "billing", upstream: "prod"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			serves, named := mux.Serves(tt.ns, tt.upstream)
			require.Equal(t, tt.wantServes, serves)
			require.Equal(t, tt.wantNamed, named)
		})
	}
}

// TestMuxForServesIndex pins a metadata rule that can only pick the
// upstream the request reaches anyway: "orders" goes to cloud with or without
// x-env, so the codec server must resolve it there rather than also reading it
// as a local name on onprem, which labels it differently.
func TestMuxForServesIndex(t *testing.T) {
	t.Parallel()

	mux := router.MuxFor(prepared(t, config.Routing{
		DefaultUpstream: "cloud",
		Rules: []config.RoutingRule{
			{Upstream: "onprem", Match: config.RoutingMatch{Namespace: "legacy-*"}},
			{Upstream: "cloud", Match: config.RoutingMatch{Metadata: map[string]string{"x-env": "prod"}}},
		},
	}))

	acct, err := namespace.NewRules("", ".acct", nil)
	require.NoError(t, err)

	idx, err := namespace.NewIndex([]namespace.Binding{
		{Upstream: "onprem"},
		{Upstream: "cloud", Wire: acct, Label: acct},
	}, mux.Serves, nil)
	require.NoError(t, err)

	got, err := idx.Resolve("orders")
	require.NoError(t, err)
	require.Equal(t, namespace.Identity{Upstream: "cloud", Local: "orders", Wire: "orders.acct", Label: "orders.acct"}, got)
}

// prepared returns r after preparing it inside a minimal config with one
// upstream per name r references.
func prepared(t testing.TB, r config.Routing) config.Routing {
	t.Helper()

	names := map[string]struct{}{"primary": {}}
	for _, n := range []string{r.DefaultUpstream, r.SystemUpstream} {
		if n != "" {
			names[n] = struct{}{}
		}
	}

	for _, rr := range r.Rules {
		names[rr.Upstream] = struct{}{}
	}

	cfg := &config.Config{Listen: config.ListenConfig{HostPort: ":8080"}, Routing: r}
	for i, n := range slices.Sorted(maps.Keys(names)) {
		cfg.Upstreams = append(cfg.Upstreams, config.Upstream{
			Name:   n,
			Listen: config.ListenConfig{HostPort: fmt.Sprintf("127.0.0.1:%d", 7233+i)},
		})
	}

	require.NoError(t, cfg.Prepare())

	return cfg.Routing
}
