package router

import (
	"context"
	"maps"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/internal/services"
	"go.temporal.io/proxy/internal/transport/meta"
)

type (
	// Target is the routing result returned by Director.Resolve on success: the
	// chosen upstream's name (always non-empty), its namespace binding, and the
	// handler that serves the stream. Handle receives the routed stream, whose
	// context carries the request's [namespace.Identity] on that upstream when
	// the request names a namespace. On a non-nil error the Target is unused and
	// callers must ignore its fields.
	Target struct {
		Upstream string
		Binding  *namespace.Binding
		Handle   grpc.StreamHandler
	}

	// routedStream is the gateway's stream as a Target's handler sees it: the same
	// stream, with a context carrying the identity the router resolved. The
	// identity lives here so binding it costs no allocation beyond the stream.
	routedStream struct {
		grpc.ServerStream
		ctx context.Context
		id  namespace.Identity
	}
)

// Handler returns a grpc.StreamHandler suitable for grpc.UnknownServiceHandler.
// A method whose service a does not allow is rejected with Unimplemented before
// any upstream work, so the proxy answers as a server that does not implement it
// rather than revealing that an upstream might. It reads the request namespace
// from the [meta.Target] that [PeekInterceptor] resolved, asks d for the
// upstream, and hands the stream to the Target's handler with the first frame
// still buffered and the request's [namespace.Identity] on its context.
func Handler(d Director, a services.Allowlist) grpc.StreamHandler {
	return func(srv any, serverStream grpc.ServerStream) error {
		ctx := serverStream.Context()
		method, err := rpc.FullMethod(ctx)
		if err != nil {
			return err
		}

		if svc := rpc.Service(method); !a.Allows(svc) {
			return status.Errorf(codes.Unimplemented, "unknown service %q", svc)
		}

		// An absent Target means PeekInterceptor did not run, so the namespace is
		// unknown rather than empty. Routing on the difference would quietly send
		// every request to the default upstream, so say so instead.
		peeked := meta.TargetFrom(ctx)
		if peeked.FullName == "" {
			return status.Error(codes.Internal, "router: no target on the request context")
		}

		inMD, _ := metadata.FromIncomingContext(ctx)
		target, err := d.Resolve(ctx, method, peeked.Namespace, maps.Clone(inMD))
		if err != nil {
			return err
		}

		// Without a binding no later stage could map the namespace, so the request
		// would reach the upstream under the wrong name.
		if target.Binding == nil {
			return status.Errorf(codes.Internal, "router: upstream %q has no namespace binding", target.Upstream)
		}

		// The identity is bound once here, from the namespace the router read, as a
		// context value a client cannot forge. A request naming no namespace gets
		// none rather than one built from an empty name.
		rs := &routedStream{ServerStream: serverStream, ctx: ctx}
		if peeked.Namespace != "" {
			rs.id = target.Binding.Identify(peeked.Namespace)
			rs.ctx = namespace.With(rs.ctx, &rs.id)
		}

		return target.Handle(srv, rs)
	}
}

// Context returns the context carrying the request's namespace identity.
func (s *routedStream) Context() context.Context { return s.ctx }
