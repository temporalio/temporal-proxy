package proxy_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/transport/connect"
	"go.temporal.io/proxy/internal/transport/meta"
)

func TestResolverForStatic(t *testing.T) {
	t.Parallel()

	up := prepared(t, config.Upstream{
		Name:   "primary",
		Listen: config.ListenConfig{HostPort: "127.0.0.1:7233"},
	})

	res, err := proxy.ResolverFor(up, nil, nil)
	require.NoError(t, err)
	require.True(t, res.IsStatic(), "a plain hostPort resolves once and is reused")

	key, target, _, err := res.Resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:7233", key)
	require.Equal(t, "127.0.0.1:7233", target)
}

func TestResolverForTemplated(t *testing.T) {
	t.Parallel()

	up := prepared(t, config.Upstream{
		Name:   "cloud",
		Listen: config.ListenConfig{HostPort: "{{ .RemoteNamespace }}.tmprl.cloud:7233"},
	})

	res, err := proxy.ResolverFor(up, nil, nil)
	require.NoError(t, err)
	require.False(t, res.IsStatic(), "a templated hostPort resolves per request")
}

func TestResolverForSRV(t *testing.T) {
	t.Parallel()

	const target = "srv:///_grpc._tcp.frontend.temporal.svc"
	up := prepared(t, config.Upstream{
		Name:   "frontends",
		Listen: config.ListenConfig{HostPort: target, Insecure: true},
	})

	res, err := proxy.ResolverFor(up, nil, nil)
	require.NoError(t, err)
	require.True(t, res.IsStatic())

	_, got, opts, err := res.Resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, target, got)

	// Without the SRV builder in opts, gRPC falls back to its dns resolver and
	// the canonical target becomes "dns:///srv:///...".
	cc, err := grpc.NewClient(got, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	require.Equal(t, target, cc.CanonicalTarget())
}

func TestResolverForTemplatedHostDoesNotPinAConnectionPerNamespace(t *testing.T) {
	t.Parallel()

	// The caller picks the namespace, so each distinct one renders a distinct
	// dial target.
	up := prepared(t, config.Upstream{
		Name:   "per-namespace",
		Listen: config.ListenConfig{HostPort: "{{ .LocalNamespace }}.acme.example:7233", Insecure: true},
	})

	res, err := proxy.ResolverFor(up, nil, nil)
	require.NoError(t, err)

	const limit = 16

	pool := connect.NewPool(connect.WithTransientLimit(limit))
	t.Cleanup(func() { _ = pool.Close() })

	conn, err := connect.NewLeasedConn(pool.Transient("upstream"), res)
	require.NoError(t, err)

	// A cancelled call still resolves and pools its connection before gRPC
	// gives up, so nothing is dialed over the network.
	const distinct = 256

	keys := make([]string, 0, distinct)
	for i := range distinct {
		ctx, cancel := context.WithCancel(meta.WithNamespace(t.Context(), "ns-"+strconv.Itoa(i)))
		cancel()

		_ = conn.Invoke(ctx, "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo", nil, nil)

		key, _, _, err := res.Resolve(ctx)
		require.NoError(t, err)
		keys = append(keys, "upstream\x00"+key)
	}

	retained := 0
	for _, key := range keys {
		if cc, _ := pool.Conn(key); cc != nil {
			retained++
		}
	}

	require.Equal(t, limit, retained, "idle connections beyond the limit are closed")
}
