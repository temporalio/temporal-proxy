package e2e

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
)

// TestEndToEndTemplatedUpstreamRoutesByRenderedAddress drives the full stack
// with a single templated upstream whose port renders from the namespace, and
// proves each request reaches the upstream its namespace names.
// This exercises per-request address rendering end to end, and because two
// distinct rendered targets are both reached, it also proves the connection
// pool keys by rendered target rather than collapsing onto the first dial.
func TestEndToEndTemplatedUpstreamRoutesByRenderedAddress(t *testing.T) {
	t.Parallel()

	upA := dataplanetest.NewUpstream(t)
	upB := dataplanetest.NewUpstream(t)

	f := dataplanetest.Start(t, &config.Config{
		Routing: config.Routing{DefaultUpstream: "dynamic"},
		Upstreams: config.UpstreamList{{
			Name:   "dynamic",
			Listen: config.ListenConfig{HostPort: "127.0.0.1:{{ .LocalNamespace }}", Insecure: true},
		}},
	})

	portOf := func(up *dataplanetest.Upstream) string {
		_, port, err := net.SplitHostPort(up.Addr())
		require.NoError(t, err)

		return port
	}

	call := func(port string) {
		req := &workflowservice.QueryWorkflowRequest{Namespace: port}
		_, err := f.Client().QueryWorkflow(f.Context(), req, grpc.WaitForReady(true))
		require.NoError(t, err)
	}

	call(portOf(upA))
	call(portOf(upB))

	require.Len(t, upA.Requests(), 1, "the request naming upstream A must reach A")
	require.Len(t, upB.Requests(), 1, "the request naming upstream B must reach B")
	require.Equal(t, portOf(upA), upA.Requests()[0].(*workflowservice.QueryWorkflowRequest).GetNamespace())
	require.Equal(t, portOf(upB), upB.Requests()[0].(*workflowservice.QueryWorkflowRequest).GetNamespace())
}
