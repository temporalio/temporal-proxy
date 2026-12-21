package e2e

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/query/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
)

// TestEndToEndMetadataLabels drives a payload-carrying call through the full
// stack with a metadata label configured, and proves the caller's metadata
// reaches the labels of every request-scoped collector.
//
// The vault_ops assertion is the one that matters: that collector lives on the
// per-upstream hop, in the forwarder's outbound call rather than the gateway's
// interceptors, so it is what fails if the caller's metadata is lost in the
// handoff from gateway to forwarder.
func TestEndToEndMetadataLabels(t *testing.T) {
	t.Parallel()

	up := dataplanetest.NewUpstream(t)

	cfg := dataplanetest.Config(up)
	// Mixed case on purpose: gRPC canonicalizes metadata keys, so a config
	// written this way still has to match what arrives on the wire.
	cfg.Metrics.Labels.Metadata = []config.MetricLabel{{Header: "X-Tenant", Name: "tenant"}}
	// Encryption is what makes the per-upstream hop emit vault_ops at all.
	cfg.Encryption = config.Encryption{
		Enabled:          true,
		NamespaceBinding: config.NamespaceBindingStrict,
		Default:          &config.KeyPolicy{URI: testingKeyURI(t), Duration: time.Hour},
	}

	f := dataplanetest.Start(t, cfg)

	ctx := metadata.AppendToOutgoingContext(f.Context(), "x-tenant", "acme")
	_, err := f.Client().QueryWorkflow(ctx, queryWithPayload(), grpc.WaitForReady(true))
	require.NoError(t, err)

	// Hop 1: the gateway's own interceptor and the routing decision.
	requireLabel(t, f, "test_server_requests_total", "tenant", "acme")
	requireLabel(t, f, "test_router_decisions_total", "tenant", "acme")

	// Hop 2: the forwarder's outbound call.
	requireLabel(t, f, "test_encryption_vault_ops_total", "tenant", "acme")
}

// TestEndToEndMetadataLabelsWithoutTheHeader proves a configured label is always
// present, empty when the caller sent nothing, rather than the series being
// reported without it.
func TestEndToEndMetadataLabelsWithoutTheHeader(t *testing.T) {
	t.Parallel()

	up := dataplanetest.NewUpstream(t)

	cfg := dataplanetest.Config(up)
	cfg.Metrics.Labels.Metadata = []config.MetricLabel{{Header: "x-tenant", Name: "tenant"}}
	cfg.Encryption = config.Encryption{
		Enabled:          true,
		NamespaceBinding: config.NamespaceBindingStrict,
		Default:          &config.KeyPolicy{URI: testingKeyURI(t), Duration: time.Hour},
	}

	f := dataplanetest.Start(t, cfg)

	_, err := f.Client().QueryWorkflow(f.Context(), queryWithPayload(), grpc.WaitForReady(true))
	require.NoError(t, err)

	requireLabel(t, f, "test_server_requests_total", "tenant", "")
	requireLabel(t, f, "test_router_decisions_total", "tenant", "")
	requireLabel(t, f, "test_encryption_vault_ops_total", "tenant", "")
}

// TestEndToEndFixedLabels drives the same call with a fixed label configured
// and proves it reaches every series the proxy publishes, including the ones
// emitted off the request path that a metadata label cannot reach.
func TestEndToEndFixedLabels(t *testing.T) {
	t.Parallel()

	up := dataplanetest.NewUpstream(t)

	cfg := dataplanetest.Config(up)
	cfg.Metrics.Labels.Fixed = map[string]string{"region": "us-west-2"}
	cfg.Metrics.Labels.Metadata = []config.MetricLabel{{Header: "x-tenant", Name: "tenant"}}
	cfg.Encryption = config.Encryption{
		Enabled:          true,
		NamespaceBinding: config.NamespaceBindingStrict,
		Default:          &config.KeyPolicy{URI: testingKeyURI(t), Duration: time.Hour},
	}

	f := dataplanetest.Start(t, cfg)

	ctx := metadata.AppendToOutgoingContext(f.Context(), "x-tenant", "acme")
	_, err := f.Client().QueryWorkflow(ctx, queryWithPayload(), grpc.WaitForReady(true))
	require.NoError(t, err)

	// The request-scoped series carry both shapes at once.
	requireLabel(t, f, "test_server_requests_total", "region", "us-west-2")
	requireLabel(t, f, "test_router_decisions_total", "region", "us-west-2")
	requireLabel(t, f, "test_encryption_vault_ops_total", "region", "us-west-2")

	// The KEK and DEK series are emitted where no request metadata is in scope,
	// so a fixed label is the only way to attribute them to this proxy.
	requireLabel(t, f, "test_encryption_kek_ops_total", "region", "us-west-2")
	requireLabel(t, f, "test_encryption_dek_cache_size", "region", "us-west-2")
	requireNoLabel(t, f, "test_encryption_kek_ops_total", "tenant")
}

// queryWithPayload is a QueryWorkflow request carrying one payload, so the
// encryption interceptor on the per-upstream hop has something to seal.
func queryWithPayload() *workflowservice.QueryWorkflowRequest {
	return &workflowservice.QueryWorkflowRequest{
		Namespace: "ns1",
		Execution: &common.WorkflowExecution{WorkflowId: "wf-1"},
		Query: &query.WorkflowQuery{
			QueryType: "state",
			QueryArgs: &common.Payloads{Payloads: []*common.Payload{{
				Metadata: map[string][]byte{wireEncoding: []byte("json/plain")},
				Data:     []byte(`"hi"`),
			}}},
		},
	}
}

// requireMetricLint checks the named metric family for Prometheus lint problems.
func requireMetricLint(t *testing.T, f *dataplanetest.Fixture, family string) {
	t.Helper()

	found, err := testutil.GatherAndLint(f.Gatherer(), family)
	require.NoError(t, err)
	require.Empty(t, found, "collector %s failed prometheus linting", family)
}

// requireLabel asserts that some series in the named metric family carries
// label=want. It compares against the gathered registry rather than a scrape,
// which is equivalent: the metrics module hands that same Gatherer to its
// /metrics handler.
func requireLabel(t *testing.T, f *dataplanetest.Fixture, family, label, want string) {
	t.Helper()

	requireMetricLint(t, f, family)

	mfs, err := f.Gatherer().Gather()
	require.NoError(t, err)

	for _, mf := range mfs {
		if mf.GetName() != family {
			continue
		}

		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == label && lp.GetValue() == want {
					return
				}
			}
		}

		t.Fatalf("metric family %s has no series with %s=%q, got %v", family, label, want, mf.GetMetric())
	}

	t.Fatalf("metric family %s was never registered", family)
}

// requireNoLabel asserts that the named metric family was gathered and that no
// series in it carries the named label.
func requireNoLabel(t *testing.T, f *dataplanetest.Fixture, family, label string) {
	t.Helper()

	mfs, err := f.Gatherer().Gather()
	require.NoError(t, err)

	for _, mf := range mfs {
		if mf.GetName() != family {
			continue
		}

		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				require.NotEqual(t, label, lp.GetName(), "family %s unexpectedly carries %s", family, label)
			}
		}

		return
	}

	t.Fatalf("no metric family named %s was gathered", family)
}

func TestUnaryForwardingErrors(t *testing.T) {
	t.Parallel()

	cfg := dataplanetest.Config(dataplanetest.NewUpstream(t))
	cfg.Upstreams = append(cfg.Upstreams, config.Upstream{Name: "backup", Listen: dataplanetest.NewUpstream(t).Listen()})
	cfg.Routing.Rules = []config.RoutingRule{{Upstream: "backup", Match: config.RoutingMatch{Namespace: "secondary"}}}
	cfg.Metrics.Labels.Metadata = []config.MetricLabel{{Header: "X-Tenant", Name: "tenant"}}
	f := dataplanetest.Start(t, cfg)
	ctx := metadata.AppendToOutgoingContext(f.Context(), "x-tenant", "acme")
	_, err := f.Client().GetSystemInfo(ctx, &workflowservice.GetSystemInfoRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)
	n, err := testutil.GatherAndCount(f.Gatherer(), "test_forwarding_unary_errors_total")
	require.NoError(t, err)
	require.Zero(t, n)

	// Half-close without a request. The gateway replays EOF to the forwarder.
	stream, err := f.Conn().NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true},
		workflowservice.WorkflowService_GetSystemInfo_FullMethodName)
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())
	err = stream.RecvMsg(&workflowservice.GetSystemInfoResponse{})
	require.Equal(t, codes.Internal, status.Code(err))

	// Both upstreams return Unimplemented. Only the selected route differs.
	for _, namespace := range []string{"default", "secondary", "default"} {
		_, err = f.Client().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: namespace}, grpc.WaitForReady(true))
		require.Equal(t, codes.Unimplemented, status.Code(err))
	}
	requireMetricLint(t, f, "test_forwarding_unary_errors_total")
	require.NoError(t, testutil.GatherAndCompare(f.Gatherer(), strings.NewReader(`
# HELP test_forwarding_unary_errors_total Unary forwarding errors by upstream, method, stage and gRPC status code.
# TYPE test_forwarding_unary_errors_total counter
test_forwarding_unary_errors_total{code="Internal",method="/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",stage="receive_request",tenant="acme",upstream="workers"} 1
test_forwarding_unary_errors_total{code="Unimplemented",method="/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",stage="invoke",tenant="acme",upstream="backup"} 1
test_forwarding_unary_errors_total{code="Unimplemented",method="/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",stage="invoke",tenant="acme",upstream="workers"} 2
`), "test_forwarding_unary_errors_total"))
}
