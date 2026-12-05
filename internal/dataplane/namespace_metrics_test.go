package dataplane_test

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane"
	"go.temporal.io/proxy/internal/metrics"
)

// TestNamespaceTranslationsAtStartup checks the inventory before any request is
// sent, including an override that bypasses the default prefix and suffix.
func TestNamespaceTranslationsAtStartup(t *testing.T) {
	t.Parallel()

	cfg, err := config.Load(strings.NewReader(`
hostPort: ":8080"
metrics:
  labels:
    fixed:
      region: west
    metadata:
      - "x-tenant:tenant"
upstreams:
  - name: primary
    hostPort: "127.0.0.1:7233"
    namespaces:
      rules:
        prefix: team-
        suffix: .remote
        overrides:
          - local: orders
            remote: legacy-orders.remote
          - local: payments
            remote: team-payments.remote
  - name: secondary
    hostPort: "127.0.0.1:7234"
    namespaces:
      rules:
        overrides:
          - local: orders
            remote: legacy-orders.remote
  - name: implicit
    hostPort: "127.0.0.1:7235"
    namespaces:
      rules:
        suffix: .remote
`))
	require.NoError(t, err)
	require.False(t, cfg.Metrics.Labels.Namespace)

	reg := prometheus.NewPedanticRegistry()
	f := metrics.New("tmprl_proxy", promauto.With(metrics.WithFixedLabels(reg, cfg.Metrics.Labels.Fixed)))
	_, err = dataplane.NewReporters(f, cfg, false)
	require.NoError(t, err)

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP tmprl_proxy_namespace_translation_info Configured explicit namespace translations, with a constant value of 1.
# TYPE tmprl_proxy_namespace_translation_info gauge
tmprl_proxy_namespace_translation_info{local_namespace="orders",region="west",remote_namespace="legacy-orders.remote",upstream="primary"} 1
tmprl_proxy_namespace_translation_info{local_namespace="orders",region="west",remote_namespace="legacy-orders.remote",upstream="secondary"} 1
tmprl_proxy_namespace_translation_info{local_namespace="payments",region="west",remote_namespace="team-payments.remote",upstream="primary"} 1
`), "tmprl_proxy_namespace_translation_info"))
}

func TestNamespaceTranslationsWithoutOverrides(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewPedanticRegistry()
	cfg := &config.Config{Upstreams: config.UpstreamList{{
		Name: "primary",
		Namespaces: config.NamespaceConfig{Rules: config.NamespaceRules{
			Prefix: "team-", Suffix: ".remote",
		}},
	}}}
	_, err := dataplane.NewReporters(metrics.New("tmprl_proxy", promauto.With(reg)), cfg, false)
	require.NoError(t, err)
	n, err := testutil.GatherAndCount(reg, "tmprl_proxy_namespace_translation_info")
	require.NoError(t, err)
	require.Zero(t, n)
}
