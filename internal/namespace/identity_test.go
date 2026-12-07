package namespace_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/namespace"
)

func TestBindingIdentify(t *testing.T) {
	t.Parallel()

	suffix := mustRules(t, "", ".acct")
	legacy := mustRules(t, "legacy-", "")

	cases := []struct {
		name    string
		binding namespace.Binding
		want    namespace.Identity
	}{
		{
			name: "no rules",
			want: namespace.Identity{Local: "orders", Wire: "orders", Label: "orders"},
		},
		{
			name:    "label follows wire",
			binding: namespace.Binding{Upstream: "cloud", Wire: suffix, Label: suffix},
			want:    namespace.Identity{Upstream: "cloud", Local: "orders", Wire: "orders.acct", Label: "orders.acct"},
		},
		{
			name:    "label from other rules",
			binding: namespace.Binding{Upstream: "cloud", Wire: suffix, Label: legacy},
			want:    namespace.Identity{Upstream: "cloud", Local: "orders", Wire: "orders.acct", Label: "legacy-orders"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tc.want, tc.binding.Identify("orders"))
		})
	}
}

func TestFromWithoutIdentityIsNil(t *testing.T) {
	t.Parallel()

	require.Nil(t, namespace.From(t.Context()))
}

func TestWithRoundTrips(t *testing.T) {
	t.Parallel()

	id := &namespace.Identity{Upstream: "u", Local: "orders", Wire: "orders.acct", Label: "orders.acct"}

	require.Same(t, id, namespace.From(namespace.With(t.Context(), id)))
}

func mustRules(t *testing.T, prefix, suffix string) namespace.Rules {
	t.Helper()

	r, err := namespace.NewRules(prefix, suffix, nil)
	require.NoError(t, err)

	return r
}
