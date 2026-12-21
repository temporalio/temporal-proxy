package proxy

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/cloud"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

// CloudNamespaceDialOptions returns the dial options that reject a request whose
// wire namespace is not shaped like a Temporal Cloud namespace, with
// codes.InvalidArgument. log may be nil, which reports nothing; the request is
// still rejected.
// Callers fold them into the dial options for the upstream connection, and only
// for an upstream that is Temporal Cloud.
func CloudNamespaceDialOptions(log logger.Logger) []grpc.DialOption {
	if log != nil {
		log = log.With(tag.Component("translation"))
	}

	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(cloudNamespaceUnaryInterceptor(log)),
		grpc.WithChainStreamInterceptor(cloudNamespaceStreamInterceptor(log)),
	}
}

// cloudNamespaceUnaryInterceptor checks the wire namespace once per call.
func cloudNamespaceUnaryInterceptor(log logger.Logger) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if err := rejectNonCloudNamespace(ctx, log, method); err != nil {
			return err
		}

		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// cloudNamespaceStreamInterceptor checks the wire namespace once per stream
// open rather than once per message, since every message on a stream carries the
// same namespace.
func cloudNamespaceStreamInterceptor(log logger.Logger) grpc.StreamClientInterceptor {
	return func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		if err := rejectNonCloudNamespace(ctx, log, method); err != nil {
			return nil, err
		}

		return streamer(ctx, desc, cc, method, opts...)
	}
}

// rejectNonCloudNamespace returns codes.InvalidArgument when the request's wire
// namespace is not shaped like a Temporal Cloud namespace. It returns nil when
// the namespace is valid, and when the request carries no identity:
// namespace-less calls such as GetSystemInfo have no name to check.
//
// A Cloud upstream derives its endpoint and authorizes requests by that name, so
// a malformed one otherwise fails as an opaque stream error. The status names
// the local and remote namespaces and includes the validation error, so the
// caller can fix the request without the proxy's logs. When log is non-nil it
// also emits a debug entry.
func rejectNonCloudNamespace(ctx context.Context, log logger.Logger, method string) error {
	id := namespace.From(ctx)
	if id == nil {
		return nil
	}

	err := cloud.ValidateNamespace(id.Wire)
	if err == nil {
		return nil
	}

	if log != nil {
		log.Debug(
			"outbound namespace is not valid",
			tag.String("method", method),
			tag.String("localNamespace", id.Local),
			tag.String("remoteNamespace", id.Wire),
			tag.Error(err),
		)
	}

	return status.Errorf(
		codes.InvalidArgument,
		"local namespace %q translates to remote namespace %q, which is not a valid Temporal Cloud namespace: %v",
		id.Local,
		id.Wire,
		err,
	)
}
