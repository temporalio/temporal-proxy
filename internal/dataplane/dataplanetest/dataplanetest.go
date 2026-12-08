package dataplanetest

import (
	"cmp"
	"context"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.temporal.io/proxy/internal/app"
	"go.temporal.io/proxy/internal/auth"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane"
	"go.temporal.io/proxy/internal/httpserver"
	"go.temporal.io/proxy/internal/nexusserver"
	"go.temporal.io/proxy/internal/server"
	"go.temporal.io/proxy/internal/services"
	"go.temporal.io/proxy/pkg/logger"
)

const (
	// DefaultUpstream is the name [Config] gives the upstream it wires up.
	DefaultUpstream = "workers"

	// lifecycleTimeout bounds startup and shutdown. Both only wait on loopback
	// sockets, so anything near this is a hang rather than slowness.
	lifecycleTimeout = 10 * time.Second

	// requestTimeout bounds one call made through the fixture. Callers pass
	// grpc.WaitForReady, which blocks rather than failing while a connection is
	// down, so without a deadline a plane that never becomes routable hangs the
	// test until the package timeout instead of failing it.
	requestTimeout = 10 * time.Second
)

// Fixture is a running dataplane and the connections needed to drive it. It
// stops when the test ends.
type Fixture struct {
	t           *testing.T
	dp          *server.Server
	conn        *grpc.ClientConn
	reg         prometheus.Gatherer
	httpServer  *httpserver.Server
	nexusServer *nexusserver.Server
	clients     *dataplane.NamespaceClients
}

type (
	// Option adjusts what [Start] builds the application with.
	Option func(*options)

	options struct {
		fx []fx.Option
	}
)

// WithAuth replaces the gateway's authenticator, and wins over any Auth block in
// the config. The gateway runs it from a stream interceptor, on every stream
// including the ones it serves itself, so it is also how a test wedges the
// interceptor chain that carries every forwarded request.
func WithAuth(a auth.Authenticator) Option {
	return func(o *options) {
		o.fx = append(o.fx, fx.Decorate(func(auth.Authenticator) auth.Authenticator { return a }))
	}
}

// Config returns a minimal valid configuration: an ephemeral gateway port and
// one upstream named [DefaultUpstream] pointed at up, routed to by default.
func Config(up *Upstream) *config.Config {
	return &config.Config{
		Listen:  config.ListenConfig{HostPort: "127.0.0.1:0"},
		Routing: config.Routing{DefaultUpstream: DefaultUpstream},
		Upstreams: config.UpstreamList{{
			Name:   DefaultUpstream,
			Listen: up.Listen(),
		}},
	}
}

// DeadUpstream returns a loopback address with nothing behind it, by taking a
// port from the kernel and immediately giving it back. The window in which
// something else could claim that port is small enough to live with in a test,
// and it is the only way to name an address that is guaranteed unreachable now
// and free later.
func DeadUpstream(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	return addr
}

// Start assembles and starts the production application around cfg, so every
// collaborator, from the inbound authenticator to the encryption vault and the
// HTTP server, comes from the same graph the binary runs.
func Start(t *testing.T, cfg *config.Config, opts ...Option) *Fixture {
	t.Helper()

	o := &options{}
	for _, opt := range opts {
		opt(o)
	}

	setTestDefaults(cfg)

	// A private registry per app: reporters register their collectors during
	// construction, and Prometheus rejects a duplicate registration, so a
	// shared registry would fail the second parallel test to build a plane.
	reg := prometheus.NewRegistry()

	var dp *server.Server
	var httpSvr *httpserver.Server
	var nexusSvr *nexusserver.Server
	var clients *dataplane.NamespaceClients
	a := app.New(app.Inputs{
		Context:  t.Context(),
		Logger:   logger.NewNoopLogger(),
		Config:   config.Supply(cfg),
		Registry: reg,
	}, append(o.fx, fx.Populate(&dp, &httpSvr, &nexusSvr, &clients))...)
	require.NoError(t, a.Err())

	ctx, cancel := context.WithTimeout(t.Context(), lifecycleTimeout)
	defer cancel()
	require.NoError(t, a.Start(ctx))

	// t.Context is already cancelled by the time cleanups run, and a shutdown
	// must not inherit that.
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(stopContext(t), lifecycleTimeout)
		defer stopCancel()

		requireCleanStop(t, a.Stop(stopCtx))
	})

	fixture := newFixture(t, dp, reg, httpSvr)
	fixture.nexusServer = nexusSvr
	fixture.clients = clients
	return fixture
}

// Gatherer is the registry every collector in this plane registered with. A
// test asserts against it directly: the /metrics endpoint is bound to an
// ephemeral port nothing reports.
func (f *Fixture) Gatherer() prometheus.Gatherer { return f.reg }

// NamespaceClients is the in-process path used by the mounted HTTP handler.
func (f *Fixture) NamespaceClients() *dataplane.NamespaceClients { return f.clients }

// Addr is the address the gateway is accepting on.
func (f *Fixture) Addr() string { return f.dp.Addr().String() }

// Conn is the client connection to the gateway, for a service [Fixture.Client]
// does not cover.
func (f *Fixture) Conn() *grpc.ClientConn { return f.conn }

// HTTPAddr is the address the HTTP server is accepting on, empty when the
// configuration enabled no route group.
func (f *Fixture) HTTPAddr() string {
	if f.httpServer == nil {
		return ""
	}

	return f.httpServer.Addr().String()
}

// NexusHTTPAddr is the dedicated listener address, empty when disabled.
func (f *Fixture) NexusHTTPAddr() string {
	if f.nexusServer == nil {
		return ""
	}
	return f.nexusServer.Addr().String()
}

// Client is a WorkflowService client on the gateway connection.
func (f *Fixture) Client() workflowservice.WorkflowServiceClient {
	return workflowservice.NewWorkflowServiceClient(f.conn)
}

// Context returns a context for one request, bounded by a deadline so a call
// that never completes fails the test rather than hanging it.
func (f *Fixture) Context() context.Context {
	ctx, cancel := context.WithTimeout(f.t.Context(), requestTimeout)
	f.t.Cleanup(cancel)

	return ctx
}

// setTestDefaults sets the values these tests need that differ from the
// production defaults. Prepare only fills zero fields, so these win. Ports are
// ephemeral so parallel apps never contend, and every forwardable service is
// admitted so admission never stands in for the behavior under test.
func setTestDefaults(cfg *config.Config) {
	cfg.Listen.HostPort = cmp.Or(cfg.Listen.HostPort, "127.0.0.1:0")
	cfg.Metrics.HostPort = cmp.Or(cfg.Metrics.HostPort, "127.0.0.1:0")
	cfg.Metrics.Namespace = cmp.Or(cfg.Metrics.Namespace, "test")

	if len(cfg.AllowedServices) == 0 {
		cfg.AllowedServices = config.Services(services.Known())
	}
}

// newFixture dials the running gateway. gRPC connects lazily, so this opens
// nothing until the first request. httpSvr is nil when the configuration
// enabled no route group.
func newFixture(
	t *testing.T, dp *server.Server, reg prometheus.Gatherer, httpSvr *httpserver.Server,
) *Fixture {
	t.Helper()

	require.NotNil(t, dp.Addr(), "the gateway must be accepting once Start returns")

	conn, err := grpc.NewClient(dp.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return &Fixture{t: t, dp: dp, conn: conn, reg: reg, httpServer: httpSvr}
}

// stopContext returns a context for shutdown that does not inherit the test's
// cancellation, which has already fired by the time cleanups run.
func stopContext(t *testing.T) context.Context {
	return context.WithoutCancel(t.Context())
}

// requireCleanStop fails the test when shutdown reported an error, so a leaked
// listener or a socket that would not close is caught by every case rather than
// only by the one test that stops a plane by hand. It reports rather than
// aborts: a cleanup that calls FailNow skips the cleanups still queued behind
// it.
func requireCleanStop(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Errorf("shutdown failed: %v", err)
	}
}
