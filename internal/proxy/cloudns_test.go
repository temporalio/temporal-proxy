package proxy_test

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/cloud"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

// invalidNSMsg is the entry the cloud namespace check emits.
const invalidNSMsg = "outbound namespace is not valid"

// countingLogger counts Debug entries, which TestLogger does not expose.
type countingLogger struct {
	logger.Logger

	debugs *atomic.Int64
}

func TestCloudNamespaceDialOptionsUnary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		ctx      func(*testing.T) context.Context
		nilLog   bool
		local    string
		wire     string
		wantCode codes.Code
		wantTags []tag.Tag
	}{
		{
			name:     "cloud-shaped wire name is forwarded",
			ctx:      wireContext("orders", "orders.a1b2c"),
			wantCode: codes.Canceled,
		},
		{
			name:     "not cloud-shaped is rejected",
			ctx:      wireContext("orders", "orders."),
			local:    "orders",
			wire:     "orders.",
			wantCode: codes.InvalidArgument,
			wantTags: []tag.Tag{
				tag.String("upstream", "cloud"),
				tag.Component("translation"),
				tag.String("method", "/svc/Method"),
				tag.String("localNamespace", "orders"),
				tag.String("remoteNamespace", "orders."),
				tag.Error(cloud.ValidateNamespace("orders.")),
			},
		},
		{
			// A Cloud upstream with no translation rules expects clients to send
			// fully-qualified names, so a short one is wrong on its own.
			name:     "untranslated short name is rejected",
			ctx:      wireContext("orders", "orders"),
			local:    "orders",
			wire:     "orders",
			wantCode: codes.InvalidArgument,
			wantTags: []tag.Tag{
				tag.String("upstream", "cloud"),
				tag.Component("translation"),
				tag.String("method", "/svc/Method"),
				tag.String("localNamespace", "orders"),
				tag.String("remoteNamespace", "orders"),
				tag.Error(cloud.ValidateNamespace("orders")),
			},
		},
		{
			// Namespace-less calls such as GetSystemInfo carry no identity, so there
			// is nothing to check.
			name:     "no identity on the context",
			ctx:      func(t *testing.T) context.Context { return t.Context() },
			wantCode: codes.Canceled,
		},
		{
			name:     "nil logger still rejects",
			ctx:      wireContext("orders", "orders."),
			nilLog:   true,
			local:    "orders",
			wire:     "orders.",
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := logger.NewTestLogger()

			var passed logger.Logger
			if !tt.nilLog {
				passed = log.With(tag.String("upstream", "cloud"))
			}

			// Installed inside the namespace check, so it runs only when the check
			// forwards the call.
			var forwarded atomic.Int32
			opts := append(proxy.CloudNamespaceDialOptions(passed), grpc.WithChainUnaryInterceptor(
				func(
					ctx context.Context,
					method string,
					req, reply any,
					cc *grpc.ClientConn,
					invoker grpc.UnaryInvoker,
					opts ...grpc.CallOption,
				) error {
					forwarded.Add(1)
					return invoker(ctx, method, req, reply, cc, opts...)
				},
			))

			cc := clientWithOptions(t, "passthrough:///127.0.0.1:1", opts)

			ctx, cancel := context.WithCancel(tt.ctx(t))
			cancel()

			err := cc.Invoke(
				ctx,
				"/svc/Method",
				&workflowservice.StartWorkflowExecutionRequest{},
				&workflowservice.StartWorkflowExecutionResponse{},
			)
			require.Error(t, err)
			require.Equal(t, tt.wantCode, status.Code(err))

			if tt.wantCode != codes.InvalidArgument {
				require.Equal(t, int32(1), forwarded.Load(), "a valid namespace is still forwarded")
				require.False(t, log.Contains(invalidNSMsg))
				return
			}

			require.Equal(t, int32(0), forwarded.Load(), "an invalid namespace never reaches the upstream")
			require.Equal(t, invalidNamespaceMessage(tt.local, tt.wire), status.Convert(err).Message())

			if tt.nilLog {
				require.False(t, log.Contains(invalidNSMsg))
				return
			}

			require.True(t, log.ContainsEntry(logger.LevelDebug, invalidNSMsg, tt.wantTags...))
		})
	}
}

func TestCloudNamespaceDialOptionsStream(t *testing.T) {
	t.Parallel()

	t.Run("invalid namespace is rejected before the stream opens", func(t *testing.T) {
		t.Parallel()

		log := logger.NewTestLogger()
		debugs := new(atomic.Int64)
		counting := countingLogger{Logger: log.With(tag.String("upstream", "cloud")), debugs: debugs}

		var opened atomic.Int32
		opts := append(proxy.CloudNamespaceDialOptions(counting), grpc.WithChainStreamInterceptor(
			func(
				ctx context.Context,
				desc *grpc.StreamDesc,
				cc *grpc.ClientConn,
				method string,
				streamer grpc.Streamer,
				opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				opened.Add(1)
				return streamer(ctx, desc, cc, method, opts...)
			},
		))

		cc := clientWithOptions(t, "passthrough:///127.0.0.1:1", opts)

		cs, err := cc.NewStream(
			withIdentity(t.Context(), "orders", "orders.", "orders."),
			&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
			"/svc/Stream",
		)
		require.Nil(t, cs)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Equal(t, invalidNamespaceMessage("orders", "orders."), status.Convert(err).Message())
		require.Equal(t, int32(0), opened.Load(), "an invalid namespace never reaches the upstream")
		require.Equal(t, int64(1), debugs.Load(), "opening the stream checks once")
		require.True(t, log.ContainsEntry(
			logger.LevelDebug, invalidNSMsg,
			tag.String("upstream", "cloud"),
			tag.Component("translation"),
			tag.String("method", "/svc/Stream"),
			tag.String("localNamespace", "orders"),
			tag.String("remoteNamespace", "orders."),
			tag.Error(cloud.ValidateNamespace("orders.")),
		))
	})

	t.Run("valid namespace is checked once per open", func(t *testing.T) {
		t.Parallel()

		log := logger.NewTestLogger()
		debugs := new(atomic.Int64)
		counting := countingLogger{Logger: log.With(tag.String("upstream", "cloud")), debugs: debugs}

		// A live stream is the only way to send more than once, so this needs a real
		// server. It only drains, which is enough to keep SendMsg deterministic.
		cc := clientWithOptions(t, drainingServer(t), proxy.CloudNamespaceDialOptions(counting))

		cs, err := cc.NewStream(
			withIdentity(t.Context(), "orders", "orders.a1b2c", "orders.a1b2c"),
			&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
			"/svc/Stream",
		)
		require.NoError(t, err)

		for range 3 {
			require.NoError(t, cs.SendMsg(&workflowservice.StartWorkflowExecutionRequest{Namespace: "orders"}))
		}

		require.Equal(t, int64(0), debugs.Load(), "a valid namespace is quiet, including across messages")
		require.False(t, log.Contains(invalidNSMsg))
	})
}

// invalidNamespaceMessage is the InvalidArgument text returned for local sent
// upstream as wire.
func invalidNamespaceMessage(local, wire string) string {
	return fmt.Sprintf(
		"local namespace %q translates to remote namespace %q, which is not a valid Temporal Cloud namespace: %v",
		local,
		wire,
		cloud.ValidateNamespace(wire),
	)
}

func (c countingLogger) Debug(msg string, tags ...tag.Tag) {
	c.debugs.Add(1)
	c.Logger.Debug(msg, tags...)
}

// With keeps the counter attached to derived loggers, which matters because
// CloudNamespaceDialOptions decorates the logger it is handed.
func (c countingLogger) With(tags ...tag.Tag) logger.Logger {
	return countingLogger{Logger: c.Logger.With(tags...), debugs: c.debugs}
}

// wireContext builds a context carrying the identity of local, sent upstream as
// wire.
func wireContext(local, wire string) func(*testing.T) context.Context {
	return func(t *testing.T) context.Context {
		return withIdentity(t.Context(), local, wire, wire)
	}
}

// clientWithOptions returns a lazy client to target with opts installed. It
// dials nothing until a call is made.
func clientWithOptions(t *testing.T, target string, opts []grpc.DialOption) *grpc.ClientConn {
	t.Helper()

	cc, err := grpc.NewClient(
		target,
		append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)...,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	return cc
}

// drainingServer starts a gRPC server that accepts any method and reads every
// message until the client stops sending, and returns its address. It exists so
// a test can send on a real stream without a service implementation.
func drainingServer(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		for {
			if err := stream.RecvMsg(new(workflowservice.StartWorkflowExecutionRequest)); err != nil {
				return nil
			}
		}
	}))

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	return lis.Addr().String()
}
