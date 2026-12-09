package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/cloud"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/pkg/testutil"
	"go.temporal.io/proxy/pkg/validation"
)

// namespaceConfigYAML wraps a `namespaces:` body (each line indented to sit
// under a single named upstream) so Load produces one upstream carrying those
// translation rules.
func namespaceConfigYAML(namespacesBody string) string {
	return "hostPort: :8080\nupstreams:\n  - name: primary\n    hostPort: 127.0.0.1:7233\n    namespaces:\n" + namespacesBody
}

func TestNamespaceRules_Local(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		yaml     string
		remoteNS string
		want     string
	}{
		{
			name:     "no prefix, suffix, or override returns input unchanged",
			yaml:     namespaceConfigYAML("      rules: {}\n"),
			remoteNS: "payments",
			want:     "payments",
		},
		{
			name:     "strips configured prefix",
			yaml:     namespaceConfigYAML("      rules:\n        prefix: \"acme-\"\n"),
			remoteNS: "acme-payments",
			want:     "payments",
		},
		{
			name:     "strips configured suffix",
			yaml:     namespaceConfigYAML("      rules:\n        suffix: \".cloud\"\n"),
			remoteNS: "payments.cloud",
			want:     "payments",
		},
		{
			name:     "strips both prefix and suffix",
			yaml:     namespaceConfigYAML("      rules:\n        prefix: \"acme-\"\n        suffix: \".cloud\"\n"),
			remoteNS: "acme-payments.cloud",
			want:     "payments",
		},
		{
			name: "override wins over prefix/suffix",
			yaml: namespaceConfigYAML("      rules:\n" +
				"        prefix: \"acme-\"\n" +
				"        suffix: \".cloud\"\n" +
				"        overrides:\n" +
				"          - local: billing\n" +
				"            remote: legacy-billing-prod\n"),
			remoteNS: "legacy-billing-prod",
			want:     "billing",
		},
		{
			name: "no override match falls back to prefix/suffix stripping",
			yaml: namespaceConfigYAML("      rules:\n" +
				"        prefix: \"acme-\"\n" +
				"        overrides:\n" +
				"          - local: billing\n" +
				"            remote: legacy-billing\n"),
			remoteNS: "acme-payments",
			want:     "payments",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.Load(strings.NewReader(tc.yaml))
			require.NoError(t, err)
			require.Equal(t, tc.want, wireRules(cfg, 0).Local(tc.remoteNS))
		})
	}
}

func TestNamespaceRules_Remote(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		yaml    string
		localNS string
		want    string
	}{
		{
			name:    "no prefix, suffix, or override returns input unchanged",
			yaml:    namespaceConfigYAML("      rules: {}\n"),
			localNS: "payments",
			want:    "payments",
		},
		{
			name:    "applies configured prefix",
			yaml:    namespaceConfigYAML("      rules:\n        prefix: \"acme-\"\n"),
			localNS: "payments",
			want:    "acme-payments",
		},
		{
			name:    "applies configured suffix",
			yaml:    namespaceConfigYAML("      rules:\n        suffix: \".cloud\"\n"),
			localNS: "payments",
			want:    "payments.cloud",
		},
		{
			name:    "applies both prefix and suffix",
			yaml:    namespaceConfigYAML("      rules:\n        prefix: \"acme-\"\n        suffix: \".cloud\"\n"),
			localNS: "payments",
			want:    "acme-payments.cloud",
		},
		{
			name: "override wins over prefix/suffix",
			yaml: namespaceConfigYAML("      rules:\n" +
				"        prefix: \"acme-\"\n" +
				"        suffix: \".cloud\"\n" +
				"        overrides:\n" +
				"          - local: billing\n" +
				"            remote: legacy-billing-prod\n"),
			localNS: "billing",
			want:    "legacy-billing-prod",
		},
		{
			name: "no override match falls back to prefix/suffix wrapping",
			yaml: namespaceConfigYAML("      rules:\n" +
				"        prefix: \"acme-\"\n" +
				"        overrides:\n" +
				"          - local: billing\n" +
				"            remote: legacy-billing\n"),
			localNS: "payments",
			want:    "acme-payments",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.Load(strings.NewReader(tc.yaml))
			require.NoError(t, err)
			require.Equal(t, tc.want, wireRules(cfg, 0).Remote(tc.localNS))
		})
	}
}

func TestNamespaceMapping_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		mapping  *config.NamespaceMapping
		wantErrs []validation.Error
	}{
		{
			name:    "both local and remote set",
			mapping: &config.NamespaceMapping{Local: "billing", Remote: "legacy-billing"},
		},
		{
			name:    "missing local",
			mapping: &config.NamespaceMapping{Remote: "legacy-billing"},
			wantErrs: []validation.Error{
				{Field: "local", Message: "is required"},
			},
		},
		{
			name:    "missing remote",
			mapping: &config.NamespaceMapping{Local: "billing"},
			wantErrs: []validation.Error{
				{Field: "remote", Message: "is required"},
			},
		},
		{
			name:    "both missing",
			mapping: &config.NamespaceMapping{},
			wantErrs: []validation.Error{
				{Field: "local", Message: "is required"},
				{Field: "remote", Message: "is required"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.mapping.Validate()
			if len(tt.wantErrs) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)
			require.ElementsMatch(t, tt.wantErrs, []validation.Error(errs))
		})
	}
}

func TestNamespaceRules_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		rules      *config.NamespaceRules
		wantTuples [][2]string // (Subject, Field); empty slice means no error expected
	}{
		{
			name:  "no overrides yields no error",
			rules: &config.NamespaceRules{Prefix: "acme-", Suffix: ".cloud"},
		},
		{
			name: "valid overrides yield no error",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "billing", Remote: "legacy-billing"},
					{Local: "payments", Remote: "acme-payments"},
				},
			},
		},
		{
			name: "single invalid override stamped with its index",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Remote: "legacy-billing"},
				},
			},
			wantTuples: [][2]string{
				{"overrides[0]", "local"},
			},
		},
		{
			name: "invalid overrides keep their own indices",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "billing", Remote: "legacy-billing"},
					{Local: "payments"},
					{Remote: "legacy-orders"},
				},
			},
			wantTuples: [][2]string{
				{"overrides[1]", "remote"},
				{"overrides[2]", "local"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.rules.Validate()
			if len(tt.wantTuples) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)

			got := make([][2]string, len(errs))
			for i, e := range errs {
				got[i] = [2]string{e.Subject, e.Field}
			}

			require.ElementsMatch(t, tt.wantTuples, got)
		})
	}
}

func TestNamespaceRules_Validate_Uniqueness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rules    *config.NamespaceRules
		wantErrs []validation.Error
	}{
		{
			name: "duplicate local names reported on overrides field",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "billing", Remote: "legacy-billing"},
					{Local: "billing", Remote: "legacy-payments"},
				},
			},
			wantErrs: []validation.Error{
				{Field: "overrides[local]", Message: "contains duplicate value: billing"},
			},
		},
		{
			name: "duplicate remote names reported on overrides field",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "billing", Remote: "legacy"},
					{Local: "payments", Remote: "legacy"},
				},
			},
			wantErrs: []validation.Error{
				{Field: "overrides[remote]", Message: "contains duplicate value: legacy"},
			},
		},
		{
			name: "duplicate locals and remotes both reported",
			rules: &config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "billing", Remote: "legacy"},
					{Local: "billing", Remote: "legacy"},
				},
			},
			wantErrs: []validation.Error{
				{Field: "overrides[local]", Message: "contains duplicate value: billing"},
				{Field: "overrides[remote]", Message: "contains duplicate value: legacy"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.rules.Validate()
			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)
			require.ElementsMatch(t, tt.wantErrs, []validation.Error(errs))
		})
	}
}

func TestNamespaceConfig_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		cfg        *config.NamespaceConfig
		wantTuples [][2]string
	}{
		{
			name: "empty config yields no error",
			cfg:  &config.NamespaceConfig{},
		},
		{
			name: "rules failure surfaces with rules path prefixed onto the subject",
			cfg: &config.NamespaceConfig{
				Rules: config.NamespaceRules{
					Overrides: []config.NamespaceMapping{
						{Local: "billing"},
					},
				},
			},
			wantTuples: [][2]string{
				{"rules.overrides[0]", "remote"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.cfg.Validate()
			if len(tt.wantTuples) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)

			got := make([][2]string, len(errs))
			for i, e := range errs {
				got[i] = [2]string{e.Subject, e.Field}
			}

			require.ElementsMatch(t, tt.wantTuples, got)
		})
	}
}

func TestUpstream_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		upstream   *config.Upstream
		wantTuples [][2]string
	}{
		{
			name: "valid name and listen, no overrides",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
			},
		},
		{
			name: "missing name surfaces required error",
			upstream: &config.Upstream{
				Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
			},
			wantTuples: [][2]string{
				{"", "name"},
			},
		},
		{
			name: "templated hostPort is accepted",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.acme-cloud.tmprl.cloud:7233"},
			},
		},
		{
			name: "invalid static hostPort surfaces from Listen",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "not-a-host-port"},
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
			},
		},
		{
			name: "srv hostPort is accepted",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "srv:///_grpc._tcp.frontend.temporal.svc.cluster.local"},
			},
		},
		{
			name: "srv hostPort with a port is rejected",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "srv:///_grpc._tcp.frontend.example:7233"},
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
			},
		},
		{
			name: "host named srv is rejected rather than looked up as a record",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "srv:7233"},
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
			},
		},
		{
			name: "srv hostPort with two slashes is rejected",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "srv://frontend.example"},
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
			},
		},
		{
			name: "namespace override failure surfaces with the full namespaces path",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
				Namespaces: config.NamespaceConfig{
					Rules: config.NamespaceRules{
						Overrides: []config.NamespaceMapping{
							{Local: "billing"},
						},
					},
				},
			},
			wantTuples: [][2]string{
				{"namespaces.rules.overrides[0]", "remote"},
			},
		},
		{
			name: "connection failure surfaces with the full connection path",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
				Connection: config.ConnectionConfig{
					KeepAlive: config.KeepAliveConfig{Time: time.Second},
				},
			},
			wantTuples: [][2]string{
				{"connection.keepAlive", "time"},
			},
		},
		{
			name: "listen and namespace failures aggregate",
			upstream: &config.Upstream{
				Name:   "primary",
				Listen: config.ListenConfig{HostPort: "not-a-host-port"},
				Namespaces: config.NamespaceConfig{
					Rules: config.NamespaceRules{
						Overrides: []config.NamespaceMapping{
							{},
						},
					},
				},
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
				{"namespaces.rules.overrides[0]", "local"},
				{"namespaces.rules.overrides[0]", "remote"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.upstream.Validate()
			if len(tt.wantTuples) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)

			got := make([][2]string, len(errs))
			for i, e := range errs {
				got[i] = [2]string{e.Subject, e.Field}
			}

			require.ElementsMatch(t, tt.wantTuples, got)
		})
	}
}

func TestUpstreamCredentialsRequireTLS(t *testing.T) {
	t.Parallel()

	base := func() config.Upstream {
		return config.Upstream{
			Name:        "u",
			Listen:      config.ListenConfig{HostPort: "host:7233"},
			Credentials: &config.CredentialConfig{Static: &config.StaticCredentialConfig{APIKey: "k"}},
		}
	}

	// An absent tls block is TLS against the system roots, which is a safe place
	// to put a credential, so nothing more has to be said.
	t.Run("credentials without a tls block is accepted", func(t *testing.T) {
		t.Parallel()
		u := base()
		require.NoError(t, u.Validate())
	})

	t.Run("credentials with tls is accepted", func(t *testing.T) {
		t.Parallel()
		u := base()
		u.Listen.TLS = &config.TLSConfig{ServerName: "my-ns.acct.tmprl.cloud"}
		require.NoError(t, u.Validate())
	})

	// Only an explicit opt-out puts a credential on the wire in the clear.
	t.Run("credentials with insecure is rejected", func(t *testing.T) {
		t.Parallel()
		u := base()
		u.Listen.Insecure = true
		require.ErrorContains(t, u.Validate(), "requires TLS")
	})
}

func TestUpstreamInsecureConflictsWithTLS(t *testing.T) {
	t.Parallel()

	u := config.Upstream{
		Name:   "u",
		Listen: config.ListenConfig{HostPort: "host:7233", Insecure: true, TLS: &config.TLSConfig{}},
	}
	require.ErrorContains(t, u.Validate(), "cannot be set together with tls")
}

func TestUpstreamOutboundTLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		tls     func(t *testing.T) *config.TLSConfig
		wantErr string
	}{
		{
			name: "server name only is valid (cloud + api key)",
			tls: func(*testing.T) *config.TLSConfig {
				return &config.TLSConfig{ServerName: "my-ns.acct.tmprl.cloud"}
			},
		},
		{
			name: "CA only is valid (self-signed + api key)",
			tls: func(t *testing.T) *config.TLSConfig {
				caFile, _, _ := testutil.GenerateMTLSCerts(t)
				return &config.TLSConfig{CA: caFile, ServerName: "localhost"}
			},
		},
		{
			name: "CA plus client key pair is valid (mutual TLS)",
			tls: func(t *testing.T) *config.TLSConfig {
				caFile, certFile, keyFile := testutil.GenerateMTLSCerts(t)
				return &config.TLSConfig{CA: caFile, Cert: certFile, Key: keyFile, ServerName: "localhost"}
			},
		},
		{
			name: "self-signed leaf cert is accepted as a trust anchor (pinning)",
			// A peer proxy may present a plain self-signed leaf (IsCA=false).
			// Pinning it as the trust anchor is valid TLS, so it must validate.
			tls: func(t *testing.T) *config.TLSConfig {
				leafCert, _ := testutil.GenerateSelfSignedCert(t)
				return &config.TLSConfig{CA: leafCert, ServerName: "localhost"}
			},
		},
		{
			name: "cert without key is rejected",
			tls: func(t *testing.T) *config.TLSConfig {
				_, certFile, _ := testutil.GenerateMTLSCerts(t)
				return &config.TLSConfig{Cert: certFile}
			},
			wantErr: "certificate and key must be set together",
		},
		{
			name: "key without cert is rejected",
			tls: func(t *testing.T) *config.TLSConfig {
				_, _, keyFile := testutil.GenerateMTLSCerts(t)
				return &config.TLSConfig{Key: keyFile}
			},
			wantErr: "certificate and key must be set together",
		},
		{
			name: "client cert without CA is rejected",
			tls: func(t *testing.T) *config.TLSConfig {
				_, certFile, keyFile := testutil.GenerateMTLSCerts(t)
				return &config.TLSConfig{Cert: certFile, Key: keyFile}
			},
			wantErr: "required when a client certificate is set",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			u := config.Upstream{
				Name:   "u",
				Listen: config.ListenConfig{HostPort: "host:7233", TLS: tt.tls(t)},
			}

			err := u.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestUpstream_IsCloud(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		upstream *config.Upstream
		want     bool
	}{
		{
			name: "per-namespace endpoint",
			upstream: &config.Upstream{
				Name:   "cloud",
				Listen: config.ListenConfig{HostPort: "quickstart.a1b2c.tmprl.cloud:7233"},
			},
			want: true,
		},
		{
			name: "templated endpoint",
			upstream: &config.Upstream{
				Name:   "cloud",
				Listen: config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.tmprl.cloud:7233"},
			},
			want: true,
		},
		{
			name: "declared, address says nothing",
			upstream: &config.Upstream{
				Name:   "private-link",
				Cloud:  true,
				Listen: config.ListenConfig{HostPort: "vpce-0abc123.us-east-1.vpce.amazonaws.com:7233"},
			},
			want: true,
		},
		{
			// A private-link upstream reaches Cloud through a per-VPC hostname but
			// still pins Cloud's certificate, so the server name gives it away.
			name: "cloud server name with a private-link address",
			upstream: &config.Upstream{
				Name: "private-link",
				Listen: config.ListenConfig{
					HostPort: "vpce-0abc123.us-east-1.vpce.amazonaws.com:7233",
					TLS:      &config.TLSConfig{ServerName: "quickstart.a1b2c.tmprl.cloud"},
				},
			},
			want: true,
		},
		{
			name: "self-hosted, no TLS",
			upstream: &config.Upstream{
				Name:   "local",
				Listen: config.ListenConfig{HostPort: "localhost:7233"},
			},
		},
		{
			name: "self-hosted with TLS",
			upstream: &config.Upstream{
				Name: "local",
				Listen: config.ListenConfig{
					HostPort: "temporal.internal:7233",
					TLS:      &config.TLSConfig{ServerName: "temporal.internal"},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, tt.upstream.IsCloud())
		})
	}
}

func TestUpstream_Validate_Cloud(t *testing.T) {
	t.Parallel()

	// Every case shares a Cloud address, so IsCloud is true without the flag
	// except where the case says otherwise.
	upstream := func(rules config.NamespaceRules) *config.Upstream {
		return &config.Upstream{
			Name:       "cloud",
			Listen:     config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.tmprl.cloud:7233"},
			Namespaces: config.NamespaceConfig{Rules: rules},
		}
	}

	tests := []struct {
		name       string
		upstream   *config.Upstream
		wantTuples [][2]string
	}{
		{
			name:     "account suffix",
			upstream: upstream(config.NamespaceRules{Suffix: ".a1b2c"}),
		},
		{
			name:     "combined name and account suffix",
			upstream: upstream(config.NamespaceRules{Suffix: "-dev.a1b2c"}),
		},
		{
			name:     "name fragment can begin with a digit",
			upstream: upstream(config.NamespaceRules{Suffix: "1.a1b2c"}),
		},
		{
			name:     "longest name fragment leaves room for two local letters",
			upstream: upstream(config.NamespaceRules{Suffix: strings.Repeat("a", 37) + ".a1b2c"}),
		},
		{
			name:     "longest account id",
			upstream: upstream(config.NamespaceRules{Suffix: "-dev." + strings.Repeat("a", 20)}),
		},
		{
			name:     "existing account character semantics",
			upstream: upstream(config.NamespaceRules{Suffix: ".A_2xy"}),
		},
		{
			name:     "no rules at all",
			upstream: upstream(config.NamespaceRules{}),
		},
		{
			// The motivating bug: an unset TEMPORAL_ACCOUNT expands to empty, so
			// the suffix is a bare dot and every namespace translates to "<name>.".
			name:       "suffix is a bare dot",
			upstream:   upstream(config.NamespaceRules{Suffix: "."}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "suffix has no leading dot",
			upstream:   upstream(config.NamespaceRules{Suffix: "-prod"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "suffix account id too short",
			upstream:   upstream(config.NamespaceRules{Suffix: ".a1b"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "combined suffix account id too short",
			upstream:   upstream(config.NamespaceRules{Suffix: "-dev.a1b"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "suffix account id too long",
			upstream:   upstream(config.NamespaceRules{Suffix: "-dev." + strings.Repeat("a", 21)}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "combined suffix has no account id",
			upstream:   upstream(config.NamespaceRules{Suffix: "-dev."}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "combined suffix has an extra dot",
			upstream:   upstream(config.NamespaceRules{Suffix: "-dev.a1b2c.extra"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "account-only suffix has an extra dot",
			upstream:   upstream(config.NamespaceRules{Suffix: ".a1b2c.extra"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment ends in a hyphen",
			upstream:   upstream(config.NamespaceRules{Suffix: "-dev-.a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment is only a hyphen",
			upstream:   upstream(config.NamespaceRules{Suffix: "-.a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment contains uppercase letters",
			upstream:   upstream(config.NamespaceRules{Suffix: "-DEV.a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment contains an underscore",
			upstream:   upstream(config.NamespaceRules{Suffix: "_dev.a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment leaves room for only one local letter",
			upstream:   upstream(config.NamespaceRules{Suffix: strings.Repeat("a", 38) + ".a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name:       "name fragment leaves no room for a local letter",
			upstream:   upstream(config.NamespaceRules{Suffix: strings.Repeat("a", 39) + ".a1b2c"}),
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			name: "override remote is a cloud namespace",
			upstream: upstream(config.NamespaceRules{
				Overrides: []config.NamespaceMapping{{Local: "orders", Remote: "orders.a1b2c"}},
			}),
		},
		{
			name: "override remote is not a cloud namespace",
			upstream: upstream(config.NamespaceRules{
				Overrides: []config.NamespaceMapping{{Local: "orders", Remote: "orders"}},
			}),
			wantTuples: [][2]string{{"namespaces.rules.overrides[0]", "remote"}},
		},
		{
			name: "only the offending override is reported",
			upstream: upstream(config.NamespaceRules{
				Overrides: []config.NamespaceMapping{
					{Local: "orders", Remote: "orders.a1b2c"},
					{Local: "billing", Remote: "billing"},
				},
			}),
			wantTuples: [][2]string{{"namespaces.rules.overrides[1]", "remote"}},
		},
		{
			// An empty remote is already reported as required, so the cloud rule
			// stays quiet rather than piling a second entry onto the same field.
			name: "empty override remote reports required only",
			upstream: upstream(config.NamespaceRules{
				Overrides: []config.NamespaceMapping{{Local: "orders", Remote: ""}},
			}),
			wantTuples: [][2]string{{"namespaces.rules.overrides[0]", "remote"}},
		},
		{
			name: "declared cloud with a private-link address",
			upstream: &config.Upstream{
				Name:       "private-link",
				Cloud:      true,
				Listen:     config.ListenConfig{HostPort: "vpce-0abc123.us-east-1.vpce.amazonaws.com:7233"},
				Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{Suffix: "."}},
			},
			wantTuples: [][2]string{{"namespaces.rules", "suffix"}},
		},
		{
			// The gate is the whole point: a self-hosted upstream is free to use
			// names Cloud would reject.
			name: "self-hosted upstream is not held to cloud rules",
			upstream: &config.Upstream{
				Name:   "local",
				Listen: config.ListenConfig{HostPort: "localhost:7233"},
				Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{
					Suffix:    "-prod",
					Overrides: []config.NamespaceMapping{{Local: "orders", Remote: "orders"}},
				}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.upstream.Validate()
			if len(tt.wantTuples) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)

			got := make([][2]string, len(errs))
			for i, e := range errs {
				got[i] = [2]string{e.Subject, e.Field}
			}

			require.ElementsMatch(t, tt.wantTuples, got)
		})
	}
}

func TestUpstreamCloudSuffixRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, prefix, suffix, local, remote string
	}{
		{name: "empty suffix", local: "orders.a1b2c", remote: "orders.a1b2c"},
		{name: "account suffix", suffix: ".a1b2c", local: "orders", remote: "orders.a1b2c"},
		{name: "combined suffix", suffix: "-dev.a1b2c", local: "orders", remote: "orders-dev.a1b2c"},
		{name: "prefix and combined suffix", prefix: "team-", suffix: "-dev.a1b2c", local: "orders", remote: "team-orders-dev.a1b2c"},
		{name: "one-letter local name", suffix: "1.a1b2c", local: "a", remote: "a1.a1b2c"},
		{name: "longest name fragment", suffix: strings.Repeat("a", 37) + ".a1b2c", local: "aa", remote: strings.Repeat("a", 39) + ".a1b2c"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{
				Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
				Upstreams: config.UpstreamList{{
					Name:       "cloud",
					Listen:     config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.tmprl.cloud:7233"},
					Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{Prefix: tt.prefix, Suffix: tt.suffix}},
				}},
			}
			require.NoError(t, cfg.Prepare())
			rules := wireRules(cfg, 0)
			require.Equal(t, tt.remote, rules.Remote(tt.local))
			require.NoError(t, cloud.ValidateNamespace(rules.Remote(tt.local)))
			require.Equal(t, tt.local, rules.Local(tt.remote))
			require.Equal(t, tt.local, rules.Local(rules.Remote(tt.local)))
			require.Equal(t, tt.remote, rules.Remote(rules.Local(tt.remote)))
		})
	}
}

func TestUpstreamCloudSuffixEnvironment(t *testing.T) {
	// Setenv is process-wide, so these cases cannot run in parallel.
	tests := []struct {
		name, nameSuffix, account string
		wantErr                   bool
	}{
		{name: "account only", account: "a1b2c"},
		{name: "combined", nameSuffix: "-dev", account: "a1b2c"},
		{name: "unset account", nameSuffix: "-dev", wantErr: true},
		{name: "both unset", wantErr: true},
		{name: "invalid name fragment", nameSuffix: "_dev", account: "a1b2c", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TEST_TEMPORAL_NAME_SUFFIX", tt.nameSuffix)
			t.Setenv("TEST_TEMPORAL_ACCOUNT", tt.account)
			cfg, err := config.Load(strings.NewReader(`
hostPort: 127.0.0.1:7233
upstreams:
  - name: cloud
    hostPort: '{{ .RemoteNamespace }}.tmprl.cloud:7233'
    namespaces:
      rules:
        suffix: '${TEST_TEMPORAL_NAME_SUFFIX}.${TEST_TEMPORAL_ACCOUNT}'
`))
			if tt.wantErr {
				require.ErrorContains(t, err, "upstreams[0].namespaces.rules: suffix:")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.nameSuffix+"."+tt.account, cfg.Upstreams[0].Namespaces.Rules.Suffix)
		})
	}
}

func TestUpstreamCloudErrorPath(t *testing.T) {
	t.Parallel()

	// The flag round-trips through YAML, and a cloud failure reports the whole
	// dotted path so an operator can find the offending key.
	_, err := config.Load(strings.NewReader(`
hostPort: 127.0.0.1:7233
upstreams:
  - name: private-link
    cloud: true
    hostPort: vpce-0abc123.us-east-1.vpce.amazonaws.com:7233
    namespaces:
      rules:
        suffix: .
`))
	require.EqualError(
		t,
		err,
		`upstreams[0].namespaces.rules: suffix: must be "[<name-suffix>].<account-id>" for a Temporal Cloud upstream`,
	)
}

func TestUpstreamBindingLabelsFrom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from map[string]string // upstream name -> bindingLabelsFrom
		want validation.Errors
	}{
		{
			name: "unset is valid",
		},
		{
			name: "another upstream is valid",
			from: map[string]string{"local": "cloud"},
		},
		{
			name: "unknown upstream",
			from: map[string]string{"local": "nope"},
			want: validation.Errors{{
				Subject: "upstreams[1].namespaces",
				Field:   "bindingLabelsFrom",
				Message: `references unknown upstream "nope"`,
			}},
		},
		{
			name: "itself",
			from: map[string]string{"local": "local"},
			want: validation.Errors{{
				Subject: "upstreams[1].namespaces",
				Field:   "bindingLabelsFrom",
				Message: "must name another upstream, not this one",
			}},
		},
		{
			// One hop only, so the label never depends on a chain of settings.
			name: "an upstream that sets it too",
			from: map[string]string{"local": "cloud", "system": "local"},
			want: validation.Errors{{
				Subject: "upstreams[2].namespaces",
				Field:   "bindingLabelsFrom",
				Message: `references upstream "local", which sets bindingLabelsFrom itself`,
			}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{
				Metrics: config.Metrics{HostPort: ":9090", Namespace: "tmprl_proxy"},
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: config.UpstreamList{
					{
						Name:       "cloud",
						Listen:     config.ListenConfig{HostPort: "127.0.0.1:7233", Insecure: true},
						Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{Suffix: ".acct"}},
					},
					{Name: "local", Listen: config.ListenConfig{HostPort: "127.0.0.1:7234", Insecure: true}},
					{Name: "system", Listen: config.ListenConfig{HostPort: "127.0.0.1:7235", Insecure: true}},
				},
			}
			for i := range cfg.Upstreams {
				cfg.Upstreams[i].Namespaces.BindingLabelsFrom = tc.from[cfg.Upstreams[i].Name]
			}

			err := cfg.Prepare()
			if tc.want == nil {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.ErrorAs(t, err, &errs)
			require.Equal(t, tc.want, errs)
		})
	}
}

func TestUpstreamTemplatedHostEndsInLiteralDomain(t *testing.T) {
	t.Parallel()

	hostPortErr := [2]string{"", "hostPort"}
	serverNameErr := [2]string{"tls", "serverName"}

	tests := []struct {
		name       string
		hostPort   string
		serverName string
		wantTuples [][2]string
	}{
		{name: "domain suffix and port", hostPort: "{{ .RemoteNamespace }}.tmprl.cloud:7233"},
		{name: "domain suffix without port", hostPort: "{{ .RemoteNamespace }}.acme.example"},
		{name: "fully qualified suffix", hostPort: "{{ .RemoteNamespace }}.acme.example.:7233"},
		{name: "scheme prefix", hostPort: "dns:///{{ .RemoteNamespace }}.acme.example:7233"},
		{name: "srv target", hostPort: "srv:///_grpc._tcp.{{ .RemoteNamespace }}.svc"},
		{name: "templated port", hostPort: "127.0.0.1:{{ .LocalNamespace }}"},
		{name: "templated port on ipv6", hostPort: "[::1]:{{ .LocalNamespace }}"},
		{name: "domain suffix and templated port", hostPort: "{{ .RemoteNamespace }}.acme.example:{{ .LocalNamespace }}"},
		{name: "templated label mid-host", hostPort: `{{ .RemoteNamespace }}.{{ index .Metadata "dc" }}.acme.example:7233`},
		{name: "server name suffix", hostPort: "acme.example:7233", serverName: "{{ .RemoteNamespace }}.sni.example"},
		{name: "whole host", hostPort: `{{ index .Metadata "x-upstream" }}`, wantTuples: [][2]string{hostPortErr}},
		{name: "whole host before port", hostPort: "{{ .RemoteNamespace }}:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "host ends in action", hostPort: "api.{{ .RemoteNamespace }}:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "suffix without a dot", hostPort: "{{ .RemoteNamespace }}acme.example:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "suffix is a bare dot", hostPort: "{{ .RemoteNamespace }}.:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "suffix with a path", hostPort: "{{ .RemoteNamespace }}.acme/x:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "action in authority", hostPort: "dns://{{ .RemoteNamespace }}/acme.example:7233", wantTuples: [][2]string{hostPortErr}},
		{name: "conditional host", hostPort: `{{ if .LocalNamespace }}a.example{{ end }}:7233`, wantTuples: [][2]string{hostPortErr}},
		{
			name:       "server name ends in action",
			hostPort:   "acme.example:7233",
			serverName: "sni.{{ .RemoteNamespace }}",
			wantTuples: [][2]string{serverNameErr},
		},
		{
			name:       "whole server name",
			hostPort:   "acme.example:7233",
			serverName: "{{ .RemoteNamespace }}",
			wantTuples: [][2]string{serverNameErr},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			up := &config.Upstream{Name: "u", Listen: config.ListenConfig{HostPort: tt.hostPort}}
			if tt.serverName != "" {
				up.Listen.TLS = &config.TLSConfig{ServerName: tt.serverName}
			}

			err := up.Validate()
			if len(tt.wantTuples) == 0 {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.True(t, errors.As(err, &errs), "expected validation.Errors, got %T", err)

			got := make([][2]string, len(errs))
			for i, e := range errs {
				got[i] = [2]string{e.Subject, e.Field}
			}

			require.ElementsMatch(t, tt.wantTuples, got)
		})
	}
}

func TestUpstreamTemplatedPortIsNotReadFromMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		hostPort string
		wantErr  bool
	}{
		{name: "literal port", hostPort: "{{ .RemoteNamespace }}.acme.example:7233"},
		{name: "port from namespace", hostPort: "127.0.0.1:{{ .LocalNamespace }}"},
		{name: "port from literal action", hostPort: `127.0.0.1:{{ "7233" }}`},
		{name: "metadata in host label", hostPort: `{{ .RemoteNamespace }}.{{ index .Metadata "dc" }}.acme.example:7233`},
		{name: "metadata port", hostPort: `127.0.0.1:{{ index .Metadata "port" }}`, wantErr: true},
		{name: "metadata port on ipv6", hostPort: `[::1]:{{ index .Metadata "port" }}`, wantErr: true},
		{name: "metadata port after scheme", hostPort: `dns:///{{ .RemoteNamespace }}.acme.example:{{ .Metadata.port }}`, wantErr: true},
		{name: "metadata port suffix", hostPort: `acme.example:72{{ index .Metadata "port" }}`, wantErr: true},
		{name: "metadata port in block", hostPort: `acme.example:{{ with .Metadata }}{{ index . "port" }}{{ end }}`, wantErr: true},
		{
			name:     "metadata port through a variable",
			hostPort: `{{ $p := index .Metadata "port" }}{{ .RemoteNamespace }}.acme.example:{{ $p }}`,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			up := &config.Upstream{Name: "u", Listen: config.ListenConfig{HostPort: tt.hostPort}}

			err := up.Validate()
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}

			var errs validation.Errors
			require.ErrorAs(t, err, &errs)
			require.Len(t, errs, 1)
			require.Equal(t, "hostPort", errs[0].Field)
			require.Contains(t, errs[0].Message, "port must not be read from request metadata")
		})
	}
}

func TestUpstreamListBinding(t *testing.T) {
	t.Parallel()

	cfg, err := config.Load(strings.NewReader(`
hostPort: 127.0.0.1:7233
upstreams:
  - name: a
    hostPort: 127.0.0.1:7234
    namespaces:
      rules:
        suffix: .a
  - name: b
    hostPort: 127.0.0.1:7235
    namespaces:
      bindingLabelsFrom: a
      rules:
        suffix: .b
`))
	require.NoError(t, err)

	cases := []struct {
		name     string
		upstream int
		want     namespace.Identity
	}{
		{
			name:     "own rules",
			upstream: 0,
			want:     namespace.Identity{Upstream: "a", Local: "orders", Wire: "orders.a", Label: "orders.a"},
		},
		{
			name:     "labels from another upstream",
			upstream: 1,
			want:     namespace.Identity{Upstream: "b", Local: "orders", Wire: "orders.b", Label: "orders.a"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := cfg.Upstreams.Binding(&cfg.Upstreams[tc.upstream])
			require.Equal(t, tc.want, b.Identify("orders"))
		})
	}
}

func TestUpstreamListBindingPanicsBeforePrepare(t *testing.T) {
	t.Parallel()

	ul := config.UpstreamList{{Name: "a", Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{Suffix: ".a"}}}}

	require.PanicsWithValue(t, "config: NamespaceRules used before Config.Prepare", func() { ul.Binding(&ul[0]) })
}
