package dataplane

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/router"
	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/internal/services"
	"go.temporal.io/proxy/internal/transport/meta"
)

// NamespaceClients returns namespace-bound clients over the existing upstreams.
type NamespaceClients struct {
	mux       *router.Mux
	upstreams *upstreams
	allowlist services.Allowlist
	limiter   *proxy.DecodeLimiter
}

func newNamespaceClients(mux *router.Mux, upstreams *upstreams, allowlist services.Allowlist, limiter *proxy.DecodeLimiter) *NamespaceClients {
	return &NamespaceClients{mux: mux, upstreams: upstreams, allowlist: allowlist, limiter: limiter}
}

// ConnFor uses the same upstream, codecs, and pool as the gRPC gateway. HTTP
// callers are routed by their configured namespace, without routing metadata.
func (c *NamespaceClients) ConnFor(namespace string) (*NamespaceConn, error) {
	name, outcome := c.mux.Switch(namespace, nil)
	if namespace == "" || outcome == router.OutcomeUnroutable {
		return nil, fmt.Errorf("no upstream routes namespace %q", namespace)
	}
	upstream, ok := c.upstreams.clients[name]
	if !ok {
		return nil, fmt.Errorf("namespace %q routes to unknown upstream %q", namespace, name)
	}
	return &NamespaceConn{client: upstream, namespace: namespace, allowlist: c.allowlist, limiter: c.limiter}, nil
}

// NamespaceConn implements the unary connection used by the HTTP handler.
type NamespaceConn struct {
	client    upstreamClient
	namespace string
	allowlist services.Allowlist
	limiter   *proxy.DecodeLimiter
}

// OpenResponse holds the shared decode budget until the HTTP response is written.
func (c *NamespaceConn) OpenResponse(ctx context.Context) (context.Context, func()) {
	return c.limiter.Open(ctx, c.client.responseLimit)
}

func (c *NamespaceConn) Invoke(ctx context.Context, method string, request, reply any, opts ...grpc.CallOption) error {
	if !c.allowlist.Allows(rpc.Service(method)) {
		return status.Errorf(codes.Unimplemented, "service is not allowed: %s", rpc.Service(method))
	}
	namespaced, ok := request.(interface{ GetNamespace() string })
	if !ok || namespaced.GetNamespace() != c.namespace {
		return status.Errorf(codes.InvalidArgument, "request must name the bound namespace %q", c.namespace)
	}
	ctx = rpc.WithOutgoing(ctx, func(md metadata.MD) {
		md.Set(meta.NamespaceHeader, c.namespace)
		md.Set(meta.TemporalNamespaceHeader, c.namespace)
	})
	return c.client.conn.Invoke(ctx, method, request, reply, opts...)
}

func (c *NamespaceConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "HTTP connector only forwards unary RPCs")
}
