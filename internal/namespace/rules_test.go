package namespace_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/namespace"
)

func TestRulesMapping(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		prefix    string
		suffix    string
		overrides []namespace.Override
		local     string
		remote    string
	}{
		{name: "no rules", local: "orders", remote: "orders"},
		{name: "suffix", suffix: ".acct", local: "orders", remote: "orders.acct"},
		{name: "prefix and suffix", prefix: "p-", suffix: "-dev.a1b2c", local: "orders", remote: "p-orders-dev.a1b2c"},
		{
			name:      "override wins over suffix",
			suffix:    ".acct",
			overrides: []namespace.Override{{Local: "billing", Remote: "legacy-billing.acct"}},
			local:     "billing",
			remote:    "legacy-billing.acct",
		},
		{
			name:      "override without affixes",
			overrides: []namespace.Override{{Local: "billing", Remote: "legacy"}},
			local:     "billing",
			remote:    "legacy",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			r, err := namespace.NewRules(tc.prefix, tc.suffix, tc.overrides)
			require.NoError(t, err)

			require.Equal(t, tc.remote, r.Remote(tc.local))
			require.Equal(t, tc.local, r.Local(tc.remote))
		})
	}
}

func TestNewRules(t *testing.T) {
	t.Parallel()

	type o = namespace.Override

	cases := []struct {
		name      string
		suffix    string
		overrides []namespace.Override
		wantErr   error
		mentions  string
	}{
		{name: "duplicate local", overrides: []o{{"a", "b"}, {"a", "c"}}, wantErr: namespace.ErrDuplicate, mentions: `"a"`},
		{name: "duplicate remote", overrides: []o{{"a", "c"}, {"b", "c"}}, wantErr: namespace.ErrDuplicate, mentions: `"c"`},
		{name: "renaming override with suffix", suffix: ".acct", overrides: []o{{"billing", "legacy-billing.acct"}}},
		{name: "no affixes", overrides: []o{{"a", "b"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := namespace.NewRules("", tc.suffix, tc.overrides)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorContains(t, err, tc.mentions)
		})
	}
}

func TestRulesZeroValueIsIdentity(t *testing.T) {
	t.Parallel()

	var r namespace.Rules

	require.Equal(t, "orders", r.Remote("orders"))
	require.Equal(t, "orders", r.Local("orders"))
	require.False(t, r.Configured())
}

func TestRulesConfigured(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		prefix    string
		suffix    string
		overrides []namespace.Override
		want      bool
	}{
		{name: "nothing", want: false},
		{name: "prefix only", prefix: "p-", want: true},
		{name: "suffix only", suffix: ".acct", want: true},
		{name: "overrides only", overrides: []namespace.Override{{Local: "a", Remote: "b"}}, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			r, err := namespace.NewRules(tc.prefix, tc.suffix, tc.overrides)
			require.NoError(t, err)
			require.Equal(t, tc.want, r.Configured())
		})
	}
}
