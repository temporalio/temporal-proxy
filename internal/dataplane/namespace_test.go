package dataplane_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/metadata"

	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
)

// internalNamespaceHeader is the header the proxy once used to carry a
// request's namespace internally. No upstream may receive it.
const internalNamespaceHeader = "x-temporal-proxy-namespace"

func TestGatewayDoesNotForwardTheInternalNamespaceHeader(t *testing.T) {
	t.Parallel()

	// The namespace travels inside the proxy as a context value. The header the
	// proxy once used for it is reserved, so one a client forges is dropped
	// rather than relayed under the proxy's name.
	up := dataplanetest.NewUpstream(t)
	f := dataplanetest.Start(t, dataplanetest.Config(up))

	ctx := metadata.AppendToOutgoingContext(f.Context(), internalNamespaceHeader, "forged")
	_, err := f.Client().QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{Namespace: "orders"})
	require.NoError(t, err)

	require.Empty(t, up.Metadata().Get(internalNamespaceHeader))
}

func TestGatewayOverwritesADisagreeingNamespaceHeader(t *testing.T) {
	t.Parallel()

	// Routing and auth use the body namespace, and an upstream authorizes on
	// temporal-namespace, so the two must agree by the time the request leaves.
	up := dataplanetest.NewUpstream(t)
	f := dataplanetest.Start(t, dataplanetest.Config(up))

	ctx := metadata.AppendToOutgoingContext(f.Context(), "temporal-namespace", "billing")
	_, err := f.Client().QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{Namespace: "orders"})
	require.NoError(t, err)

	require.Equal(t, []string{"orders"}, up.Metadata().Get("temporal-namespace"))
}
