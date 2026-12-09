package codecserver_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"

	"go.temporal.io/proxy/internal/api"
	"go.temporal.io/proxy/internal/codecserver"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/httpserver"
	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/router"
	"go.temporal.io/proxy/pkg/logger"
)

// ambiguousPolicyYAML routes x to a suffixed upstream and x.acct to one with no
// rules, so a caller sending x.acct could mean either, and x carries an
// encryption policy.
const ambiguousPolicyYAML = `
hostPort: 127.0.0.1:7233
routing:
  default: cloud
  rules:
    - upstream: plain
      match:
        namespace: x.acct
upstreams:
  - name: cloud
    hostPort: cloud.example.test:7233
    namespaces:
      rules:
        suffix: .acct
  - name: plain
    hostPort: plain.example.test:7233
encryption:
  overrides:
    x:
      uri: testing://a2V5
      duration: 1h
      renewBefore: 10m
`

type contributed struct {
	fx.In
	Routes []httpserver.Route `group:"http_routes"`
}

func TestModuleContributesRoutes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		enabled bool
	}{
		{name: "none when disabled"},
		{name: "the codec routes at the root when enabled", enabled: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{HTTP: config.HTTP{CodecServer: config.CodecServer{Enabled: tc.enabled}}}

			var routes []httpserver.Route

			app := fx.New(
				fx.Supply(cfg),
				fx.Provide(func() (*proxy.Codecs, error) {
					return proxy.NewCodecs(proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit})
				}),
				fx.Provide(func() api.Connections { return api.Connections{} }),
				fx.Provide(func() *metrics.Factory {
					return metrics.New("test", promauto.With(prometheus.NewRegistry()))
				}),
				fx.Provide(func() logger.Logger { return logger.NewNoopLogger() }),
				fx.Provide(func() *router.Mux { return router.New("", "") }),
				codecserver.Module,
				fx.Invoke(func(c contributed) { routes = c.Routes }),
				fx.NopLogger,
			)
			require.NoError(t, app.Err())

			if !tc.enabled {
				require.Empty(t, routes)

				return
			}

			require.Len(t, routes, 1)
			require.Equal(t, "/", routes[0].Pattern)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(`{"payloads":[]}`))
			req.Header.Set("Content-Type", "application/json")
			routes[0].Handler.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)
		})
	}
}

// TestModuleRequiresANamespaceUnderStrict pins the fx wiring for the strict
// requirement on both routes. Keying it on anything but strict fails a row,
// dropping it from /encode fails the strict encode row, and applying it to
// /encode outside strict fails the permissive and off encode rows.
func TestModuleRequiresANamespaceUnderStrict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		binding  config.NamespaceBinding
		route    string
		wantCode int
	}{
		{name: "strict decode", binding: config.NamespaceBindingStrict, route: "/decode", wantCode: http.StatusBadRequest},
		{name: "strict encode", binding: config.NamespaceBindingStrict, route: "/encode", wantCode: http.StatusBadRequest},
		{name: "permissive decode", binding: config.NamespaceBindingPermissive, route: "/decode", wantCode: http.StatusOK},
		{name: "off decode", binding: config.NamespaceBindingOff, route: "/decode", wantCode: http.StatusOK},
		{name: "permissive encode", binding: config.NamespaceBindingPermissive, route: "/encode", wantCode: http.StatusOK},
		{name: "off encode", binding: config.NamespaceBindingOff, route: "/encode", wantCode: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := &config.Config{
				HTTP:       config.HTTP{CodecServer: config.CodecServer{Enabled: true}},
				Encryption: config.Encryption{NamespaceBinding: tc.binding},
			}

			var routes []httpserver.Route

			app := fx.New(
				fx.Supply(cfg),
				fx.Provide(func() (*proxy.Codecs, error) {
					return proxy.NewCodecs(proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit})
				}),
				fx.Provide(func() api.Connections { return api.Connections{} }),
				fx.Provide(func() *metrics.Factory {
					return metrics.New("test", promauto.With(prometheus.NewRegistry()))
				}),
				fx.Provide(func() logger.Logger { return logger.NewNoopLogger() }),
				fx.Provide(func() *router.Mux { return router.New("", "") }),
				codecserver.Module,
				fx.Invoke(func(c contributed) { routes = c.Routes }),
				fx.NopLogger,
			)
			require.NoError(t, app.Err())
			require.Len(t, routes, 1)

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, tc.route, strings.NewReader(`{"payloads":[]}`))
			req.Header.Set("Content-Type", "application/json")
			routes[0].Handler.ServeHTTP(rec, req)
			require.Equal(t, tc.wantCode, rec.Code)
		})
	}
}

// testResponseLimit is the default upstream maxResponseSize.
const testResponseLimit = 128 << 20

// testLimiter returns a pool too large for these tests to reach.
func testLimiter() *proxy.DecodeLimiter {
	return proxy.NewDecodeLimiter(1 << 40)
}

// TestModuleChecksNamespacesOnlyWhenEnabled pins that an ambiguous policy key
// fails startup only when the codec server would serve it. Building the index
// regardless fails the disabled row; skipping the check fails the enabled row.
func TestModuleChecksNamespacesOnlyWhenEnabled(t *testing.T) {
	t.Parallel()

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			t.Parallel()

			cfg, err := config.Load(strings.NewReader(ambiguousPolicyYAML))
			require.NoError(t, err)
			cfg.HTTP.CodecServer.Enabled = enabled

			app := fx.New(
				fx.Supply(cfg),
				fx.Provide(func() (*proxy.Codecs, error) {
					return proxy.NewCodecs(proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit})
				}),
				fx.Provide(func() api.Connections { return api.Connections{} }),
				fx.Provide(func() *metrics.Factory {
					return metrics.New("test", promauto.With(prometheus.NewRegistry()))
				}),
				fx.Provide(func() logger.Logger { return logger.NewNoopLogger() }),
				fx.Provide(func() *router.Mux { return router.MuxFor(cfg.Routing) }),
				codecserver.Module,
				fx.Invoke(func(contributed) {}),
				fx.NopLogger,
			)

			if !enabled {
				require.NoError(t, app.Err())
				return
			}

			require.ErrorIs(t, app.Err(), namespace.ErrAmbiguous)
			require.ErrorContains(t, app.Err(), "x.acct")
		})
	}
}

// TestModuleResolvesWireNamesUnderGlobRules pins that a glob routing rule does
// not count as naming a wire name it happens to match. Counting any rule match
// makes prod-orders.acct both the wire name of prod-orders and a local
// namespace of its own, which fails startup for an encryption override.
func TestModuleResolvesWireNamesUnderGlobRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		rules string
	}{
		{name: "prefix glob", rules: "    - upstream: cloud\n      match:\n        namespace: prod-*\n"},
		{name: "catch-all glob", rules: "    - upstream: cloud\n      match:\n        namespace: \"*\"\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := config.Load(strings.NewReader(`
hostPort: 127.0.0.1:7233
routing:
  default: oss
  rules:
` + tc.rules + `upstreams:
  - name: cloud
    hostPort: cloud.example.test:7233
    namespaces:
      rules:
        suffix: .acct
  - name: oss
    hostPort: oss.example.test:7233
encryption:
  overrides:
    prod-orders:
      uri: testing://a2V5
      duration: 1h
      renewBefore: 10m
`))
			require.NoError(t, err)
			cfg.HTTP.CodecServer.Enabled = true

			app := fx.New(
				fx.Supply(cfg),
				fx.Provide(func() (*proxy.Codecs, error) {
					return proxy.NewCodecs(proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit})
				}),
				fx.Provide(func() api.Connections { return api.Connections{} }),
				fx.Provide(func() *metrics.Factory {
					return metrics.New("test", promauto.With(prometheus.NewRegistry()))
				}),
				fx.Provide(func() logger.Logger { return logger.NewNoopLogger() }),
				fx.Provide(func() *router.Mux { return router.MuxFor(cfg.Routing) }),
				codecserver.Module,
				fx.Invoke(func(contributed) {}),
				fx.NopLogger,
			)
			require.NoError(t, app.Err())
		})
	}
}
