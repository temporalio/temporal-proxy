package proxy

import (
	"context"

	"google.golang.org/grpc"

	"go.temporal.io/proxy/internal/cloud"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

// CloudNamespaceDialOptions returns the dial options that report a request whose
// wire namespace is not shaped like a Temporal Cloud namespace. log may be nil,
// which reports nothing.
// Callers fold them into the dial options for the upstream connection, and only
// for an upstream that is Temporal Cloud.
//
// This is diagnostic: nothing is rejected and the request travels unchanged.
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
		logNonCloudNamespace(ctx, log, method)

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
		logNonCloudNamespace(ctx, log, method)

		return streamer(ctx, desc, cc, method, opts...)
	}
}

// logNonCloudNamespace emits a debug entry when the request's wire namespace is
// not shaped like a Temporal Cloud namespace. A Cloud upstream derives its
// endpoint and authorizes requests by that name, so a malformed one otherwise
// fails as an opaque DNS or NotFound error.
//
// It is a no-op when log is nil, and when the request carries no identity:
// namespace-less calls such as GetSystemInfo have no name to check.
func logNonCloudNamespace(ctx context.Context, log logger.Logger, method string) {
	if log == nil {
		return
	}

	id := namespace.From(ctx)
	if id == nil {
		return
	}

	err := cloud.ValidateNamespace(id.Wire)
	if err == nil {
		return
	}

	log.Debug(
		"outbound namespace is not valid",
		tag.String("method", method),
		tag.String("localNamespace", id.Local),
		tag.String("remoteNamespace", id.Wire),
		tag.Error(err),
	)
}
