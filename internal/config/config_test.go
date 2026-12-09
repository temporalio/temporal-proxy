package config_test

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/services"
	"go.temporal.io/proxy/pkg/validation"
)

// upstreamYAML is the smallest upstreams block that passes validation.
const upstreamYAML = "upstreams:\n  - name: primary\n    hostPort: 127.0.0.1:7233\n"

type errReader struct{ err error }

func TestLoad(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		yaml    string
		want    *config.Config
		wantErr bool
	}{
		{
			name: "valid config",
			yaml: "hostPort: :8080\n" + upstreamYAML,
			want: &config.Config{
				Listen:          config.ListenConfig{HostPort: ":8080"},
				Upstreams:       []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
				AllowedServices: config.Services(services.Default()),
				Metrics:         defaultMetrics(),
			},
		},
		{
			name:    "invalid YAML",
			yaml:    "{unclosed",
			wantErr: true,
		},
		{
			name:    "empty hostPort",
			yaml:    "hostPort: \"\"\n" + upstreamYAML,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := config.Load(strings.NewReader(tc.yaml))
			if tc.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.NoError(t, tc.want.Prepare())
			require.Equal(t, tc.want, got)
		})
	}
}

// Load is the only path that exercises the yaml tag, so a typo there would
// silently leave every plaintext upstream dialing TLS.
func TestLoad_UpstreamInsecure(t *testing.T) {
	t.Parallel()

	cfg, err := config.Load(strings.NewReader(
		"hostPort: :8080\nupstreams:\n  - name: local\n    hostPort: localhost:7233\n    insecure: true\n",
	))
	require.NoError(t, err)
	require.True(t, cfg.Upstreams[0].Listen.Insecure)
}

// This covers the whole path from the yaml keys to the rule that rejects them
// together.
func TestLoadUpstreamInsecureWithTLSIsRejected(t *testing.T) {
	t.Parallel()

	_, err := config.Load(strings.NewReader(
		"hostPort: :8080\nrouting:\n  default: local\n" +
			"upstreams:\n  - name: local\n    hostPort: localhost:7233\n    insecure: true\n    tls: {}\n",
	))
	require.ErrorContains(t, err, "cannot be set together with tls")
}

func TestLoad_EncryptionURLs(t *testing.T) {
	t.Parallel()

	const doc = upstreamYAML + `hostPort: :8080
encryption:
  enabled: true
  namespaceBinding: strict
  default:
    uri: awskms://alias/primary
    decryptURIs:
      - gcpkms://projects/p
      - "testing://y"
    duration: 1h
    renewBefore: 10m
`

	got, err := config.Load(strings.NewReader(doc))
	require.NoError(t, err)

	def := got.Encryption.Default
	require.NotNil(t, def)
	require.Equal(t, "awskms://alias/primary", def.URI.String())
	require.Equal(t, []string{"gcpkms://projects/p", "testing://y"}, urlStrings(def.DecryptURIs))
	require.Equal(t, time.Hour, def.Duration)
	require.Equal(t, 10*time.Minute, def.RenewBefore)
}

func TestLoadRejectsUnknownKeys(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		yaml string
		key  string
	}{
		{
			name: "top level",
			yaml: "hostPort: :8080\nhostPrt: :8081\n" + upstreamYAML,
			key:  "hostPrt",
		},
		{
			name: "inline field in a list item",
			yaml: "hostPort: :8080\n" + upstreamYAML + "    hostPrt: 127.0.0.1:7234\n",
			key:  "hostPrt",
		},
		{
			name: "misnamed decrypt-only keys",
			yaml: "hostPort: :8080\n" + upstreamYAML + `encryption:
  enabled: true
  namespaceBinding: off
  default:
    uri: testing://a
    duration: 1h
    renewBefore: 10m
    decryptOnlyURIs:
      - testing://b
`,
			key: "decryptOnlyURIs",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := config.Load(strings.NewReader(tc.yaml))
			require.ErrorContains(t, err, `unknown field "`+tc.key+`"`)
		})
	}
}

func TestLoadAllowsXPrefixedKeys(t *testing.T) {
	t.Parallel()

	const doc = `hostPort: :8080
x-upstream: &upstream
  hostPort: a.tmprl.cloud:7233
upstreams:
  - name: cloud
    <<: *upstream
`

	cfg, err := config.Load(strings.NewReader(doc))
	require.NoError(t, err)
	require.Equal(t, "a.tmprl.cloud:7233", cfg.Upstreams[0].Listen.HostPort)
}

// TestLoadErrorsOmitExpandedSecrets is not parallel because it uses t.Setenv.
// Decoding runs after ${VAR} expansion, so an error that quotes the source
// lines around the failure would print the expanded secret. The secret holds a
// slash because url.Parse reads the text before one as a port and quotes it, so
// each fragment is checked rather than the whole value.
func TestLoadErrorsOmitExpandedSecrets(t *testing.T) {
	const secret = "s3cr3t/api-key"

	t.Setenv("CONFIG_TEST_API_KEY", secret)

	upstream := func(extra string) string {
		return "hostPort: :8080\nupstreams:\n  - name: cloud\n    hostPort: a.tmprl.cloud:7233\n" +
			"    credentials:\n      static:\n        apiKey: ${CONFIG_TEST_API_KEY}\n" + extra
	}

	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "unknown field",
			yaml:    upstream("    insecur: true\n"),
			wantErr: `unknown field "insecur"`,
		},
		{
			name:    "type mismatch",
			yaml:    upstream("    insecure: [true]\n"),
			wantErr: "cannot unmarshal",
		},
		{
			name:    "syntax error",
			yaml:    upstream("    insecure: true: false\n"),
			wantErr: "[8:",
		},
		{
			name: "invalid url",
			yaml: upstream("") + "encryption:\n  default:\n" +
				"    uri: \"vault://user:${CONFIG_TEST_API_KEY}@%zz\"\n",
			wantErr: "invalid url",
		},
		{
			name: "invalid url with a valid host",
			yaml: upstream("") + "encryption:\n  default:\n" +
				"    uri: \"vault://user:${CONFIG_TEST_API_KEY}@host\"\n",
			wantErr: "invalid url",
		},
		{
			name:    "invalid duration",
			yaml:    upstream("") + "health:\n  interval: ${CONFIG_TEST_API_KEY}\n",
			wantErr: "invalid duration",
		},
		{
			name:    "invalid byte size",
			yaml:    upstream("") + "compression:\n  maxDecodedInFlight: 1${CONFIG_TEST_API_KEY}\n",
			wantErr: "invalid byte size",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Load(strings.NewReader(tc.yaml))
			require.ErrorContains(t, err, tc.wantErr)

			for frag := range strings.SplitSeq(secret, "/") {
				require.NotContains(t, err.Error(), frag)
			}
		})
	}
}

func TestLoad_InvalidEncryptionURL(t *testing.T) {
	t.Parallel()

	// %zz is an invalid percent-escape, so url.Parse rejects it. Asserting on the
	// wrapper prefix proves the failure came through the URL unmarshaler, not
	// goccy's generic "string where mapping expected" decode error.
	const doc = "encryption:\n  default:\n    uri: \"%zz\"\n"

	_, err := config.Load(strings.NewReader(doc))
	require.ErrorContains(t, err, "invalid url")
}

// TestLoad_EnvVarExpansion is not parallel because t.Setenv cannot be used in parallel tests.
func TestLoad_EnvVarExpansion(t *testing.T) {
	t.Run("set var is substituted", func(t *testing.T) {
		t.Setenv("CONFIG_TEST_HOST_PORT", ":9090")

		got, err := config.Load(strings.NewReader("hostPort: ${CONFIG_TEST_HOST_PORT}\n" + upstreamYAML))
		require.NoError(t, err)
		require.Equal(t, ":9090", got.Listen.HostPort)
	})

	t.Run("unset var becomes empty string", func(t *testing.T) {
		require.NoError(t, os.Unsetenv("CONFIG_TEST_UNSET_VAR"))

		_, err := config.Load(strings.NewReader("hostPort: ${CONFIG_TEST_UNSET_VAR}\n" + upstreamYAML))
		require.ErrorContains(t, err, "hostPort: is not a valid host:port")
	})
}

func TestLoad_ReadError(t *testing.T) {
	t.Parallel()

	_, err := config.Load(&errReader{err: errors.New("boom")})
	require.ErrorContains(t, err, "boom")
}

func TestLoadFile(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		content string
		want    *config.Config
		wantErr bool
	}{
		{
			name:    "valid file",
			content: "hostPort: :7233\n" + upstreamYAML,
			want: &config.Config{
				Listen:          config.ListenConfig{HostPort: ":7233"},
				Upstreams:       []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
				AllowedServices: config.Services(services.Default()),
				Metrics:         defaultMetrics(),
			},
		},
		{
			name:    "invalid YAML in file",
			content: "{unclosed",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))

			got, err := config.LoadFile(path)
			if tc.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.NoError(t, tc.want.Prepare())
			require.Equal(t, tc.want, got)
		})
	}
}

func TestLoadFile_MissingFile(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFile(filepath.Join(t.TempDir(), "does-not-exist.yaml"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestConfig_Validate(t *testing.T) {
	t.Parallel()

	validUpstreams := func() []config.Upstream {
		return []config.Upstream{{
			Name:   "primary",
			Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
		}}
	}

	// A default key policy that is valid except for renewBefore, so the failure
	// surfaces from deep inside Encryption and proves the subject path composes.
	badPolicy := validKeyPolicy(t)
	badPolicy.RenewBefore = 2 * badPolicy.Duration

	tests := []struct {
		name       string
		cfg        *config.Config
		wantTuples [][2]string // (Subject, Field); empty slice means no error expected
	}{
		{
			name: "valid hostPort, no TLS",
			cfg: &config.Config{
				Metrics:   defaultMetrics(),
				Listen:    config.ListenConfig{HostPort: ":8080"},
				Upstreams: validUpstreams(),
			},
		},
		{
			name: "invalid hostPort surfaces from ListenConfig",
			cfg: &config.Config{
				Metrics:   defaultMetrics(),
				Listen:    config.ListenConfig{HostPort: "localhost"},
				Upstreams: validUpstreams(),
			},
			wantTuples: [][2]string{{"", "hostPort"}},
		},
		{
			name: "broken TLS surfaces with tls subject stamped by parent",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen: config.ListenConfig{
					HostPort: ":8080",
					TLS:      &config.TLSConfig{}, // empty -> "a server certificate is required"
				},
				Upstreams: validUpstreams(),
			},
			wantTuples: [][2]string{
				{"tls", "cert"},
			},
		},
		{
			name: "hostPort and TLS failures aggregate",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen: config.ListenConfig{
					HostPort: "localhost",
					TLS:      &config.TLSConfig{},
				},
				Upstreams: validUpstreams(),
			},
			wantTuples: [][2]string{
				{"", "hostPort"},
				{"tls", "cert"},
			},
		},
		{
			name: "no upstreams surfaces on the upstreams field",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
			},
			wantTuples: [][2]string{{"", "upstreams"}},
		},
		{
			name: "missing upstream hostPort surfaces with indexed upstream subject",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{{
					Name: "primary",
				}},
			},
			wantTuples: [][2]string{{"upstreams[0]", "hostPort"}},
		},
		{
			name: "empty upstream name surfaces with indexed upstream subject",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{{
					Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
				}},
			},
			wantTuples: [][2]string{{"upstreams[0]", "name"}},
		},
		{
			name: "duplicate upstream names surface on the upstreams[name] field",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{
					{Name: "dup", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
					{Name: "dup", Listen: config.ListenConfig{HostPort: "127.0.0.1:7234"}},
				},
			},
			wantTuples: [][2]string{{"", "upstreams[name]"}},
		},
		{
			name: "enabled encryption without default surfaces with encryption subject",
			cfg: &config.Config{
				Metrics:    defaultMetrics(),
				Listen:     config.ListenConfig{HostPort: ":8080"},
				Encryption: config.Encryption{Enabled: true},
				Upstreams:  validUpstreams(),
			},
			wantTuples: [][2]string{{"encryption", "default"}},
		},
		{
			name: "invalid default policy surfaces with composed encryption.default subject",
			cfg: &config.Config{
				Metrics:    defaultMetrics(),
				Listen:     config.ListenConfig{HostPort: ":8080"},
				Encryption: config.Encryption{Default: &badPolicy, NamespaceBinding: config.NamespaceBindingStrict},
				Upstreams:  validUpstreams(),
			},
			wantTuples: [][2]string{{"encryption.default", "renewBefore"}},
		},
		{
			name: "a health timeout that outlasts the interval surfaces with the health subject",
			cfg: &config.Config{
				Metrics:   defaultMetrics(),
				Listen:    config.ListenConfig{HostPort: ":8080"},
				Health:    config.Health{Interval: time.Second, Timeout: 2 * time.Second},
				Upstreams: validUpstreams(),
			},
			wantTuples: [][2]string{{"health", "timeout"}},
		},
		{
			name: "templated upstream hostPort is accepted",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{{
					Name:   "templated",
					Listen: config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.acme-cloud.tmprl.cloud:7233"},
				}},
			},
		},
		{
			// One response at an upstream's limit must fit in the pool, or it could
			// never be decoded, however idle the proxy.
			name: "an upstream response limit past maxDecodedInFlight",
			cfg: &config.Config{
				Metrics: defaultMetrics(),
				Listen:  config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{
					{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
					{
						Name:       "large",
						Listen:     config.ListenConfig{HostPort: "127.0.0.1:7234"},
						Connection: config.ConnectionConfig{MaxResponseSize: 1 << 30},
					},
				},
			},
			wantTuples: [][2]string{{"compression", "maxDecodedInFlight"}},
		},
		{
			name: "maxDecodedInFlight equal to the largest upstream response limit",
			cfg: &config.Config{
				Metrics:     defaultMetrics(),
				Listen:      config.ListenConfig{HostPort: ":8080"},
				Compression: config.Compression{MaxDecodedInFlight: 1 << 30},
				Upstreams: []config.Upstream{{
					Name:       "large",
					Listen:     config.ListenConfig{HostPort: "127.0.0.1:7233"},
					Connection: config.ConnectionConfig{MaxResponseSize: 1 << 30},
				}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.cfg.Prepare()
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

func TestConfig_Validate_RoutingReferences(t *testing.T) {
	t.Parallel()

	base := func(r config.Routing) *config.Config {
		return &config.Config{
			Listen:  config.ListenConfig{HostPort: ":8080"},
			Metrics: defaultMetrics(),
			Routing: r,
			Upstreams: []config.Upstream{
				{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
				{Name: "system", Listen: config.ListenConfig{HostPort: "127.0.0.1:7234"}},
			},
		}
	}

	tests := []struct {
		name       string
		cfg        *config.Config
		wantTuples [][2]string
	}{
		{
			name: "default and system reference known upstreams",
			cfg:  base(config.Routing{DefaultUpstream: "primary", SystemUpstream: "system"}),
		},
		{
			name:       "unknown default upstream",
			cfg:        base(config.Routing{DefaultUpstream: "missing"}),
			wantTuples: [][2]string{{"routing", "default"}},
		},
		{
			name:       "unknown system upstream",
			cfg:        base(config.Routing{SystemUpstream: "missing"}),
			wantTuples: [][2]string{{"routing", "system"}},
		},
		{
			name: "rule references known upstream",
			cfg: base(config.Routing{Rules: []config.RoutingRule{
				{Upstream: "primary", Match: config.RoutingMatch{Namespace: "payments"}},
			}}),
		},
		{
			name: "rule references unknown upstream",
			cfg: base(config.Routing{Rules: []config.RoutingRule{
				{Upstream: "missing", Match: config.RoutingMatch{Namespace: "payments"}},
			}}),
			wantTuples: [][2]string{{"routing.rules[0]", "upstream"}},
		},
		{
			name: "rule with empty upstream is required, not a bad reference",
			cfg: base(config.Routing{Rules: []config.RoutingRule{
				{Match: config.RoutingMatch{Namespace: "payments"}},
			}}),
			wantTuples: [][2]string{{"routing.rules[0]", "upstream"}},
		},
		{
			name: "unknown default, system, and rule aggregate",
			cfg: base(config.Routing{
				DefaultUpstream: "missing",
				SystemUpstream:  "gone",
				Rules: []config.RoutingRule{
					{Upstream: "nope", Match: config.RoutingMatch{Namespace: "payments"}},
				},
			}),
			wantTuples: [][2]string{
				{"routing", "default"},
				{"routing", "system"},
				{"routing.rules[0]", "upstream"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertTuples(t, tt.cfg.Prepare(), tt.wantTuples)
		})
	}
}

func TestConfig_Validate_ExternalAuthReferences(t *testing.T) {
	t.Parallel()

	base := func(ext *config.ExternalAuthConfig) *config.Config {
		return &config.Config{
			Listen:    config.ListenConfig{HostPort: ":8080"},
			Metrics:   defaultMetrics(),
			Upstreams: []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
			ExtensionServers: config.ExtensionServerList{
				{Name: "policy", Listen: config.ListenConfig{HostPort: "127.0.0.1:9000"}},
			},
			Auth: &config.AuthConfig{External: ext},
		}
	}

	tests := []struct {
		name       string
		cfg        *config.Config
		wantTuples [][2]string
	}{
		{
			name: "names a configured extension server",
			cfg:  base(&config.ExternalAuthConfig{Name: "policy"}),
		},
		{
			name:       "names an extension server that does not exist",
			cfg:        base(&config.ExternalAuthConfig{Name: "absent"}),
			wantTuples: [][2]string{{"auth.external", "name"}},
		},
		{
			name: "an empty name is required, not a bad reference",
			cfg:  base(&config.ExternalAuthConfig{}),
			// Reported once by the required check rather than twice, since an
			// absent name gives the reference rule no server to report.
			wantTuples: [][2]string{{"auth.external", "name"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertTuples(t, tt.cfg.Prepare(), tt.wantTuples)
		})
	}
}

func TestConfigPrepareRejectsAnEmptyAuthBlock(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		Listen:    config.ListenConfig{HostPort: ":8080"},
		Metrics:   defaultMetrics(),
		Upstreams: []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
		Auth:      &config.AuthConfig{},
	}

	require.ErrorContains(t, cfg.Prepare(), "exactly one of external, staticToken, or jwks must be set")
}

func TestConfigPrepareCodecServerAuthReferences(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		enabled    bool
		wantTuples [][2]string
	}{
		{name: "enabled codec server naming an unknown server", enabled: true,
			wantTuples: [][2]string{{"http.codecServer.auth.external", "name"}}},
		{name: "disabled codec server is not checked", enabled: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{
				Metrics:   defaultMetrics(),
				Listen:    config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
				HTTP: config.HTTP{
					Listen: config.ListenConfig{HostPort: "127.0.0.1:8081"},
					CodecServer: config.CodecServer{
						Enabled: tt.enabled,
						Auth:    &config.AuthConfig{External: &config.ExternalAuthConfig{Name: "nope"}},
					},
				},
			}

			assertTuples(t, cfg.Prepare(), tt.wantTuples)
		})
	}
}

func TestConfig_ValidateRejectsDuplicateHostPorts(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		Listen:  config.ListenConfig{HostPort: "127.0.0.1:8443"},
		Metrics: defaultMetrics(),
		Upstreams: []config.Upstream{
			{Name: "a", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
			{Name: "b", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
		},
	}

	err := cfg.Prepare()
	require.Error(t, err)
	require.ErrorContains(t, err, "upstreams[hostPort]")
}

func TestUpstream_IsTemplated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		listen config.ListenConfig
		want   bool
	}{
		{name: "templated hostPort", listen: config.ListenConfig{HostPort: "{{ .LocalNamespace }}.acme.cloud:7233"}, want: true},
		{name: "static hostPort", listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}},
		{name: "templated server name", want: true, listen: config.ListenConfig{
			HostPort: "127.0.0.1:7233",
			TLS:      &config.TLSConfig{ServerName: "{{ .RemoteNamespace }}.acme.cloud"},
		}},
		{name: "static server name", listen: config.ListenConfig{
			HostPort: "127.0.0.1:7233",
			TLS:      &config.TLSConfig{ServerName: "static.acme.cloud"},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{
				Listen:    config.ListenConfig{HostPort: ":8080"},
				Upstreams: []config.Upstream{{Name: "primary", Listen: tt.listen}},
			}
			require.NoError(t, cfg.Prepare())
			require.Equal(t, tt.want, cfg.Upstreams[0].IsTemplated())
		})
	}

	require.Panics(t, func() { (&config.Upstream{}).IsTemplated() })
}

func TestConfigPrepareUpstreamTemplateErrors(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		Listen: config.ListenConfig{HostPort: ":8080"},
		Upstreams: []config.Upstream{{Name: "primary", Listen: config.ListenConfig{
			HostPort: "{{ .Nope }}.acme.cloud:7233",
			TLS:      &config.TLSConfig{ServerName: "{{ .Nope }}"},
		}}},
	}

	assertTuples(t, cfg.Prepare(), [][2]string{
		{"upstreams[0]", "hostPort"},
		{"upstreams[0].tls", "serverName"},
	})
}

func (e *errReader) Read(_ []byte) (int, error) { return 0, e.err }

func defaultMetrics() config.Metrics {
	return config.Metrics{HostPort: ":9090", Namespace: "tmprl_proxy"}
}

func urlStrings(us []url.URL) []string {
	out := make([]string, len(us))
	for i := range us {
		out[i] = us[i].String()
	}

	return out
}

func TestConfigPrepare(t *testing.T) {
	t.Parallel()

	minimal := func() *config.Config {
		return &config.Config{
			Listen:    config.ListenConfig{HostPort: ":8080"},
			Upstreams: []config.Upstream{{Name: "primary", Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"}}},
		}
	}

	t.Run("fills defaults into zero fields only", func(t *testing.T) {
		t.Parallel()

		cfg := minimal()
		cfg.Metrics.Namespace = "custom"

		require.NoError(t, cfg.Prepare())
		require.Equal(t, ":9090", cfg.Metrics.HostPort)
		require.Equal(t, "custom", cfg.Metrics.Namespace)
		require.Equal(t, config.Services(services.Default()), cfg.AllowedServices)
	})

	t.Run("is idempotent on a prepared config", func(t *testing.T) {
		t.Parallel()

		cfg := minimal()
		require.NoError(t, cfg.Prepare())
		first := *cfg

		require.NoError(t, cfg.Prepare())
		require.Equal(t, first.AllowedServices, cfg.AllowedServices)
		require.Equal(t, first.Metrics, cfg.Metrics)
	})

	t.Run("reports validation errors", func(t *testing.T) {
		t.Parallel()

		require.ErrorContains(t, (&config.Config{}).Prepare(), "at least one upstream is required")
	})
}

func TestLoadRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	_, err := config.Load(strings.NewReader("hostPort: \":8080\"\n"))
	require.ErrorContains(t, err, "at least one upstream is required")
}

func TestLoadNamespaceOverridesTranslate(t *testing.T) {
	t.Parallel()

	cfg, err := config.Load(strings.NewReader(`
hostPort: ":8080"
upstreams:
  - name: primary
    hostPort: "127.0.0.1:7233"
    namespaces:
      rules:
        suffix: ".acct"
        overrides:
          - local: legacy
            remote: legacy-prod.acct
`))
	require.NoError(t, err)

	rules := wireRules(cfg, 0)
	require.Equal(t, "legacy-prod.acct", rules.Remote("legacy"))
	require.Equal(t, "legacy", rules.Local("legacy-prod.acct"))
	require.Equal(t, "payments.acct", rules.Remote("payments"))
}

func TestConfigPrepareGoBuiltOverridesTranslate(t *testing.T) {
	t.Parallel()

	cfg := preparedWithRules(t, config.NamespaceRules{
		Overrides: []config.NamespaceMapping{{Local: "a", Remote: "b"}},
	})
	require.Equal(t, "b", wireRules(cfg, 0).Remote("a"))
}

func TestConfigPrepareRecompiles(t *testing.T) {
	t.Parallel()

	cfg := preparedWithRules(t, config.NamespaceRules{
		Overrides: []config.NamespaceMapping{{Local: "a", Remote: "b"}},
	})

	cfg.Upstreams[0].Namespaces.Rules.Overrides[0].Remote = "c"
	require.NoError(t, cfg.Prepare())
	require.Equal(t, "c", wireRules(cfg, 0).Remote("a"))
}

func TestConfigPrepareFailureClearsCompiledState(t *testing.T) {
	t.Parallel()

	cfg := preparedWithRules(t, config.NamespaceRules{})
	cfg.Listen.HostPort = "not a host port"
	require.Error(t, cfg.Prepare())

	require.Panics(t, func() { cfg.Upstreams.Binding(&cfg.Upstreams[0]) })
}

// preparedWithRules returns a minimal prepared config whose only upstream uses
// rules.
func preparedWithRules(t *testing.T, rules config.NamespaceRules) *config.Config {
	t.Helper()

	cfg := &config.Config{
		Listen: config.ListenConfig{HostPort: ":8080"},
		Upstreams: []config.Upstream{{
			Name:       "primary",
			Listen:     config.ListenConfig{HostPort: "127.0.0.1:7233"},
			Namespaces: config.NamespaceConfig{Rules: rules},
		}},
	}
	require.NoError(t, cfg.Prepare())

	return cfg
}

// wireRules returns the compiled rules the upstream at i translates request
// names with.
func wireRules(cfg *config.Config, i int) namespace.Rules {
	return cfg.Upstreams.Binding(&cfg.Upstreams[i]).Wire
}
