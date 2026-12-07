package router_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/protoutil"
	"go.temporal.io/proxy/internal/router"
	"go.temporal.io/proxy/internal/server"
	"go.temporal.io/proxy/internal/services"
)

type (
	// recordingDirector captures what Resolve was called with and returns a fixed
	// connection.
	recordingDirector struct {
		cc *grpc.ClientConn

		mu        sync.Mutex
		calls     int
		method    string
		namespace string
		md        map[string][]string
	}

	// recordingReflector captures what Attributes was called with and returns a
	// fixed namespace. It is safe for the handler goroutine to write while the test
	// goroutine reads via snapshot.
	recordingReflector struct {
		ns string

		mu      sync.Mutex
		calls   int
		method  string
		payload []byte
	}

	stubDirector struct {
		upstream string
		cc       *grpc.ClientConn
	}

	// handlerDirector routes every request to handle, served in process.
	handlerDirector struct {
		handle  grpc.StreamHandler
		binding *namespace.Binding
	}

	// unboundDirector returns a Target with no Binding, which production never
	// builds.
	unboundDirector struct {
		handle grpc.StreamHandler
	}

	stubReflector struct{}

	// stubAllowlist admits everything. The handler tests dial a mix of stub services
	// and the generated health client, so enumerating them here would silently
	// deny a test the day someone adds another. Admission has its own test, and
	// the real allowlist is covered in the services package.
	stubAllowlist struct{}
)

// countDesc is a client-streaming stand-in whose Sum reads request messages until
// the client half-closes, then reports how many it saw. Counting is what lets a
// test see how the peek interceptor's replayed first frame combines with the rest
// of the stream: too few means a message was swallowed, too many means one was
// replayed twice.
var countDesc = grpc.ServiceDesc{
	ServiceName: "test.v1.Count",
	HandlerType: (*any)(nil),
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Sum",
			ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				n := 0
				for {
					err := stream.RecvMsg(new(grpc_health_v1.HealthCheckRequest))
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						return err
					}
					n++
				}
				return stream.SendMsg(&grpc_health_v1.HealthCheckResponse{
					Status: grpc_health_v1.HealthCheckResponse_ServingStatus(n),
				})
			},
		},
	},
}

func TestHandlerForwardsUnary(t *testing.T) {
	t.Parallel()

	relay := newRelayToUpstream(t, func(s *grpc.Server) {
		grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	})

	resp, err := grpc_health_v1.NewHealthClient(relay).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.GetStatus())
}

func TestHandlerForwardsServerStream(t *testing.T) {
	t.Parallel()

	relay := newRelayToUpstream(t, func(s *grpc.Server) {
		grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	stream, err := grpc_health_v1.NewHealthClient(relay).Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)

	resp, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.GetStatus())
}

func TestHandlerPropagatesError(t *testing.T) {
	t.Parallel()

	relay := newRelayToUpstream(t, func(s *grpc.Server) {
		grpc_health_v1.RegisterHealthServer(s, health.NewServer())
	})

	_, err := grpc_health_v1.NewHealthClient(relay).Check(
		t.Context(),
		&grpc_health_v1.HealthCheckRequest{Service: "does-not-exist"},
	)
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestHandlerRejectsDisallowedService(t *testing.T) {
	t.Parallel()

	// Admission runs before any routing work, so a denied method never reaches
	// the Director and the client is told the service is not implemented rather
	// than that it could not be routed.
	director := &recordingDirector{}

	allowlist := services.NewAllowlist([]string{services.WorkflowService})
	relayLis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.ChainStreamInterceptor(router.PeekInterceptor(stubReflector{}, allowlist)),
		grpc.UnknownServiceHandler(router.Handler(director, allowlist)),
	)
	serve(t, relay, relayLis)

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })

	err := relayConn.Invoke(
		t.Context(),
		"/test.v1.Echo/Ping",
		&grpc_health_v1.HealthCheckRequest{},
		new(grpc_health_v1.HealthCheckResponse),
	)
	require.Error(t, err)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "test.v1.Echo")

	calls, _, _, _ := director.snapshot()
	require.Zero(t, calls, "a denied method must not reach the Director")
}

func TestHandlerRoutesUsingReflectorAndDirector(t *testing.T) {
	t.Parallel()

	echoDesc := grpc.ServiceDesc{
		ServiceName: "test.v1.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					in := new(grpc_health_v1.HealthCheckRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
				},
			},
		},
	}

	reflector := &recordingReflector{ns: "ns-from-reflector"}
	var director *recordingDirector
	relay := newRelayWith(
		t,
		func(s *grpc.Server) { s.RegisterService(&echoDesc, nil) },
		func(cc *grpc.ClientConn) router.Director {
			director = &recordingDirector{cc: cc}
			return director
		},
		reflector,
	)

	ctx := metadata.AppendToOutgoingContext(t.Context(), "x-route", "gold")
	resp := new(grpc_health_v1.HealthCheckResponse)
	require.NoError(t, relay.Invoke(ctx, "/test.v1.Echo/Ping", &grpc_health_v1.HealthCheckRequest{Service: "abc"}, resp))
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.GetStatus())

	// The Reflector is handed the method and the raw bytes of the first frame.
	rCalls, rMethod, rPayload := reflector.snapshot()
	require.Equal(t, 1, rCalls)
	require.Equal(t, "/test.v1.Echo/Ping", rMethod)
	gotReq := new(grpc_health_v1.HealthCheckRequest)
	require.NoError(t, proto.Unmarshal(rPayload, gotReq))
	require.Equal(t, "abc", gotReq.GetService())

	// The Director is handed the extracted namespace and the incoming metadata.
	dCalls, dMethod, dNS, dMD := director.snapshot()
	require.Equal(t, 1, dCalls)
	require.Equal(t, "/test.v1.Echo/Ping", dMethod)
	require.Equal(t, "ns-from-reflector", dNS)
	require.Equal(t, []string{"gold"}, dMD["x-route"])
}

func TestHandlerForwardsEmptyMessageHalfClose(t *testing.T) {
	t.Parallel()

	reflector := &recordingReflector{ns: "unused"}
	var director *recordingDirector
	relay := newRelayWith(
		t,
		func(s *grpc.Server) { s.RegisterService(&countDesc, nil) },
		func(cc *grpc.ClientConn) router.Director {
			director = &recordingDirector{cc: cc}
			return director
		},
		reflector,
	)

	stream, err := relay.NewStream(
		t.Context(),
		&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
		"/test.v1.Count/Sum",
	)
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend()) // Half-close without ever sending a message.

	resp := new(grpc_health_v1.HealthCheckResponse)
	require.NoError(t, stream.RecvMsg(resp))
	require.Equal(t, 0, int(resp.GetStatus()), "upstream should observe zero request messages")
	require.ErrorIs(t, stream.RecvMsg(new(grpc_health_v1.HealthCheckResponse)), io.EOF)

	// With no first frame, there is nothing to peek, so the Reflector is skipped
	// and the Director routes with an empty namespace.
	rCalls, _, _ := reflector.snapshot()
	require.Zero(t, rCalls)

	dCalls, _, dNS, _ := director.snapshot()
	require.Equal(t, 1, dCalls)
	require.Empty(t, dNS)
}

func TestHandlerForwardsEveryClientMessage(t *testing.T) {
	t.Parallel()

	// The peek interceptor takes the first message off the wire and replays it, so
	// a client stream is the one place its bookkeeping shows: the upstream has to
	// see the replayed frame exactly once and then every later message. A wrong
	// count here means the relay is either swallowing or duplicating requests.
	reflector := &recordingReflector{ns: "orders"}
	relay := newRelayWith(
		t,
		func(s *grpc.Server) { s.RegisterService(&countDesc, nil) },
		func(cc *grpc.ClientConn) router.Director { return stubDirector{cc: cc} },
		reflector,
	)

	stream, err := relay.NewStream(
		t.Context(),
		&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
		"/test.v1.Count/Sum",
	)
	require.NoError(t, err)

	const sent = 3
	for i := range sent {
		require.NoError(t, stream.SendMsg(&grpc_health_v1.HealthCheckRequest{
			Service: fmt.Sprintf("msg-%d", i),
		}))
	}
	require.NoError(t, stream.CloseSend())

	resp := new(grpc_health_v1.HealthCheckResponse)
	require.NoError(t, stream.RecvMsg(resp))
	require.Equal(t, sent, int(resp.GetStatus()), "upstream must observe every request message exactly once")

	// Only the first message is peeked, however many follow it.
	calls, _, _ := reflector.snapshot()
	require.Equal(t, 1, calls)
}

func TestHandlerPropagatesHeaderAndTrailer(t *testing.T) {
	t.Parallel()

	echoDesc := grpc.ServiceDesc{
		ServiceName: "test.v1.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					_ = grpc.SetHeader(ctx, metadata.Pairs("x-test-header", "hdr"))
					_ = grpc.SetTrailer(ctx, metadata.Pairs("x-test-trailer", "trl"))
					in := new(grpc_health_v1.HealthCheckRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
				},
			},
		},
	}

	relay := newRelayToUpstream(t, func(s *grpc.Server) {
		s.RegisterService(&echoDesc, nil)
	})

	var header, trailer metadata.MD
	resp := new(grpc_health_v1.HealthCheckResponse)
	err := relay.Invoke(
		t.Context(),
		"/test.v1.Echo/Ping",
		&grpc_health_v1.HealthCheckRequest{},
		resp,
		grpc.Header(&header),
		grpc.Trailer(&trailer),
	)
	require.NoError(t, err)
	require.Equal(t, []string{"hdr"}, header.Get("x-test-header"))
	require.Equal(t, []string{"trl"}, trailer.Get("x-test-trailer"))
}

func TestHandlerForwardsHeaderOnlyResponse(t *testing.T) {
	t.Parallel()

	streamDesc := grpc.ServiceDesc{
		ServiceName: "test.v1.Stream",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "HeaderOnly",
				ServerStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					return stream.SetHeader(metadata.Pairs("x-header-only", "yes"))
				},
			},
		},
	}

	relay := newRelayToUpstream(t, func(s *grpc.Server) {
		s.RegisterService(&streamDesc, nil)
	})

	stream, err := relay.NewStream(
		t.Context(),
		&grpc.StreamDesc{ServerStreams: true},
		"/test.v1.Stream/HeaderOnly",
	)
	require.NoError(t, err)
	require.NoError(t, stream.SendMsg(&grpc_health_v1.HealthCheckRequest{}))
	require.NoError(t, stream.CloseSend())

	md, err := stream.Header()
	require.NoError(t, err)
	require.Equal(t, []string{"yes"}, md.Get("x-header-only"))

	// Stream completes cleanly with no message.
	require.ErrorIs(t, stream.RecvMsg(new(grpc_health_v1.HealthCheckResponse)), io.EOF)
}

func TestHandlerCoHostsLocalHealthWithForwarding(t *testing.T) {
	t.Parallel()

	echoDesc := grpc.ServiceDesc{
		ServiceName: "test.v1.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					in := new(grpc_health_v1.HealthCheckRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
				},
			},
		},
	}

	upstreamLis := bufconn.Listen(1024 * 1024)
	upstream := grpc.NewServer()
	upstream.RegisterService(&echoDesc, nil)
	serve(t, upstream, upstreamLis)

	upstreamConn := dialBufconn(t, upstreamLis)
	t.Cleanup(func() { _ = upstreamConn.Close() })

	svr, err := server.New(
		server.WithStreamInterceptor(router.PeekInterceptor(stubReflector{}, stubAllowlist{})),
		server.WithUnknownServiceHandler(router.Handler(stubDirector{cc: upstreamConn}, stubAllowlist{})),
		server.WithServerCodec(router.Codec()),
	)
	require.NoError(t, err)

	relayLis := bufconn.Listen(1024 * 1024)
	errCh := make(chan error, 1)
	go func() { errCh <- svr.Serve(t.Context(), relayLis) }()

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })

	hResp, err := grpc_health_v1.NewHealthClient(relayConn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, hResp.GetStatus())

	eResp := new(grpc_health_v1.HealthCheckResponse)
	require.NoError(t, relayConn.Invoke(t.Context(), "/test.v1.Echo/Ping", &grpc_health_v1.HealthCheckRequest{}, eResp))
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, eResp.GetStatus())

	require.NoError(t, svr.Stop(t.Context()))
	require.NoError(t, <-errCh)
}

func TestForwardToReturnsStreamSetupFailure(t *testing.T) {
	t.Parallel()

	echoDesc := grpc.ServiceDesc{
		ServiceName: "test.v1.Echo",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					return &grpc_health_v1.HealthCheckResponse{}, dec(new(grpc_health_v1.HealthCheckRequest))
				},
			},
		},
	}

	upstreamLis := bufconn.Listen(1024 * 1024)
	upstream := grpc.NewServer()
	upstream.RegisterService(&echoDesc, nil)
	serve(t, upstream, upstreamLis)

	// A closed connection makes NewStream fail synchronously, with Canceled for a
	// connection that is closing, so that failure is what reaches the caller.
	brokenConn := dialBufconn(t, upstreamLis)
	require.NoError(t, brokenConn.Close())

	relayLis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.ChainStreamInterceptor(router.PeekInterceptor(stubReflector{}, stubAllowlist{})),
		grpc.UnknownServiceHandler(router.Handler(stubDirector{upstream: "primary", cc: brokenConn}, stubAllowlist{})),
	)
	serve(t, relay, relayLis)

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })

	err := relayConn.Invoke(t.Context(), "/test.v1.Echo/Ping", &grpc_health_v1.HealthCheckRequest{}, new(grpc_health_v1.HealthCheckResponse))
	require.Equal(t, codes.Canceled, status.Code(err))
}

func TestHandlerServesATargetsHandlerInProcess(t *testing.T) {
	t.Parallel()

	// A Target's handler gets the gateway's own stream: the first message, replayed
	// from the peek buffer, decodes into the handler's type; the routed namespace,
	// not one the caller sent as metadata, is the identity on its context; and
	// what the handler sets on the stream reaches the caller.
	type seen struct{ service, namespace string }
	got := make(chan seen, 1)

	handle := func(_ any, ss grpc.ServerStream) error {
		req := new(grpc_health_v1.HealthCheckRequest)
		if err := ss.RecvMsg(req); err != nil {
			return err
		}
		got <- seen{service: req.GetService(), namespace: namespace.From(ss.Context()).Local}

		if err := ss.SetHeader(metadata.Pairs("x-header", "h")); err != nil {
			return err
		}
		ss.SetTrailer(metadata.Pairs("x-trailer", "t"))

		return ss.SendMsg(&grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING})
	}

	relayLis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.ChainStreamInterceptor(router.PeekInterceptor(&recordingReflector{ns: "orders"}, stubAllowlist{})),
		grpc.UnknownServiceHandler(router.Handler(handlerDirector{handle: handle}, stubAllowlist{})),
	)
	serve(t, relay, relayLis)

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })

	ctx := metadata.AppendToOutgoingContext(t.Context(), "x-temporal-proxy-namespace", "forged")
	var header, trailer metadata.MD
	resp := new(grpc_health_v1.HealthCheckResponse)
	err := relayConn.Invoke(
		ctx,
		"/test.v1.Echo/Ping",
		&grpc_health_v1.HealthCheckRequest{Service: "abc"},
		resp,
		grpc.Header(&header),
		grpc.Trailer(&trailer),
	)
	require.NoError(t, err)

	require.Equal(t, seen{service: "abc", namespace: "orders"}, <-got)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.GetStatus())
	require.Equal(t, []string{"h"}, header.Get("x-header"))
	require.Equal(t, []string{"t"}, trailer.Get("x-trailer"))
}

func TestHandlerBindsIdentity(t *testing.T) {
	t.Parallel()

	suffix, err := namespace.NewRules("", ".acct", nil)
	require.NoError(t, err)

	cases := []struct {
		name   string
		peeked string
		want   *namespace.Identity
	}{
		{
			name:   "namespace",
			peeked: "orders",
			want:   &namespace.Identity{Upstream: "u", Local: "orders", Wire: "orders.acct", Label: "orders"},
		},
		{name: "no namespace", peeked: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := make(chan *namespace.Identity, 1)
			handle := func(_ any, ss grpc.ServerStream) error {
				got <- namespace.From(ss.Context())
				return ss.SendMsg(&grpc_health_v1.HealthCheckResponse{})
			}

			director := handlerDirector{handle: handle, binding: &namespace.Binding{Upstream: "u", Wire: suffix}}
			conn := relayTo(t, &recordingReflector{ns: tc.peeked}, director)

			err := conn.Invoke(t.Context(), "/test.v1.Echo/Ping", &grpc_health_v1.HealthCheckRequest{}, new(grpc_health_v1.HealthCheckResponse))
			require.NoError(t, err)
			require.Equal(t, tc.want, <-got)
		})
	}
}

func TestHandlerRejectsTargetWithoutBinding(t *testing.T) {
	t.Parallel()

	// A Target without a Binding would forward a request whose namespace no
	// later stage can map, so the handler refuses it instead.
	handle := func(_ any, ss grpc.ServerStream) error {
		return ss.SendMsg(&grpc_health_v1.HealthCheckResponse{})
	}
	conn := relayTo(t, &recordingReflector{ns: "orders"}, unboundDirector{handle: handle})

	err := conn.Invoke(t.Context(), "/test.v1.Echo/Ping", &grpc_health_v1.HealthCheckRequest{}, new(grpc_health_v1.HealthCheckResponse))
	require.Equal(t, codes.Internal, status.Code(err))
}

func TestHandlerRequiresPeekInterceptor(t *testing.T) {
	t.Parallel()

	// Without the peek interceptor there is no Target, so the handler cannot know
	// the namespace. It says so instead of routing with an empty one: a namespace
	// silently missing would send every request to the default upstream.
	// The upstream answers normally, so dropping the guard makes this request
	// succeed outright rather than fail for an incidental reason.
	upstreamLis := bufconn.Listen(1024 * 1024)
	upstream := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(upstream, health.NewServer())
	serve(t, upstream, upstreamLis)

	upstreamConn := dialBufconn(t, upstreamLis)
	t.Cleanup(func() { _ = upstreamConn.Close() })

	director := &recordingDirector{cc: upstreamConn}

	relayLis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.UnknownServiceHandler(router.Handler(director, stubAllowlist{})),
	)
	serve(t, relay, relayLis)

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })

	// The relay does not register health, so this reaches the unknown-service
	// handler and would be forwarded to the upstream that does.
	_, err := grpc_health_v1.NewHealthClient(relayConn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "no target")

	calls, _, _, _ := director.snapshot()
	require.Zero(t, calls, "an unrouted request must not reach the Director")
}

func (d handlerDirector) Resolve(context.Context, string, string, map[string][]string) (router.Target, error) {
	b := d.binding
	if b == nil {
		b = &namespace.Binding{}
	}

	return router.Target{Upstream: "in-process", Binding: b, Handle: d.handle}, nil
}

func (d unboundDirector) Resolve(context.Context, string, string, map[string][]string) (router.Target, error) {
	return router.Target{Upstream: "in-process", Handle: d.handle}, nil
}

func (s stubDirector) Resolve(context.Context, string, string, map[string][]string) (router.Target, error) {
	return router.Target{Upstream: s.upstream, Binding: &namespace.Binding{}, Handle: router.ForwardTo(s.cc)}, nil
}

func (stubReflector) Attributes(string, []byte) protoutil.Attributes { return protoutil.Attributes{} }

func (stubAllowlist) Allows(string) bool { return true }

// ServiceNames has nothing to report: this stub admits by rule rather than from
// a set, and the handler never enumerates.
func (stubAllowlist) ServiceNames() []string { return nil }

func (r *recordingReflector) Attributes(method string, payload []byte) protoutil.Attributes {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.method = method
	r.payload = bytes.Clone(payload)
	return protoutil.Attributes{Namespace: r.ns}
}

func (r *recordingReflector) snapshot() (calls int, method string, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, r.method, bytes.Clone(r.payload)
}

func (d *recordingDirector) Resolve(_ context.Context, method, ns string, md map[string][]string) (router.Target, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	d.method = method
	d.namespace = ns
	d.md = md
	return router.Target{Upstream: "test-upstream", Binding: &namespace.Binding{}, Handle: router.ForwardTo(d.cc)}, nil
}

func (d *recordingDirector) snapshot() (calls int, method, namespace string, md map[string][]string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls, d.method, d.namespace, d.md
}

// relayTo serves Handler over d behind the peek interceptor with r, and
// returns a client connection to it.
func relayTo(t *testing.T, r router.Reflector, d router.Director) *grpc.ClientConn {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.ChainStreamInterceptor(router.PeekInterceptor(r, stubAllowlist{})),
		grpc.UnknownServiceHandler(router.Handler(d, stubAllowlist{})),
	)
	serve(t, relay, lis)

	conn := dialBufconn(t, lis)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func dialBufconn(t testing.TB, lis *bufconn.Listener) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
	)
	require.NoError(t, err)
	conn.Connect()
	return conn
}

func serve(t testing.TB, srv *grpc.Server, lis *bufconn.Listener) {
	t.Helper()
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
}

// newTestReporter builds a Reporter backed by a fresh registry, using the
// production namespace and subsystem so emitted series match the
// tmprl_proxy_router_* names, for tests that need to observe (or discard) what
// the handler records.
func newTestReporter(t testing.TB, upstreams ...string) (*router.Reporter, *prometheus.Registry) {
	t.Helper()
	return newLabeledTestReporter(t, metrics.MetadataLabels{}, upstreams...)
}

// newLabeledTestReporter is newTestReporter for the cases that care what
// metadata labels do to the label set and to pre-resolution.
func newLabeledTestReporter(
	t testing.TB,
	labels metrics.MetadataLabels,
	upstreams ...string,
) (*router.Reporter, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	factory := metrics.New("tmprl_proxy", promauto.With(reg)).ForSubsystem("router")
	return router.NewReporter(factory, upstreams, labels), reg
}

// newRelayToUpstream stands up a fake upstream (configured by registerUpstream),
// then a bare relay server that forwards all methods to it via router.Handler
// using pass-through routing. Returns a client conn pointed at the relay.
func newRelayToUpstream(t testing.TB, registerUpstream func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()

	return newRelayWith(
		t, registerUpstream,
		func(cc *grpc.ClientConn) router.Director { return stubDirector{cc: cc} },
		stubReflector{},
	)
}

// newRelayWith is like newRelayToUpstream but lets the caller supply the Director,
// Reflector, and Reporter, so tests can observe how the handler routes and what
// it records. makeDirector receives the connection to the fake upstream.
func newRelayWith(
	t testing.TB,
	registerUpstream func(*grpc.Server),
	makeDirector func(cc *grpc.ClientConn) router.Director,
	reflector router.Reflector,
) *grpc.ClientConn {
	t.Helper()

	upstreamLis := bufconn.Listen(1024 * 1024)
	upstream := grpc.NewServer()
	registerUpstream(upstream)
	serve(t, upstream, upstreamLis)

	upstreamConn := dialBufconn(t, upstreamLis)
	t.Cleanup(func() { _ = upstreamConn.Close() })

	relayLis := bufconn.Listen(1024 * 1024)
	relay := grpc.NewServer(
		grpc.ForceServerCodecV2(router.Codec()),
		grpc.ChainStreamInterceptor(router.PeekInterceptor(reflector, stubAllowlist{})),
		grpc.UnknownServiceHandler(router.Handler(makeDirector(upstreamConn), stubAllowlist{})),
	)
	serve(t, relay, relayLis)

	relayConn := dialBufconn(t, relayLis)
	t.Cleanup(func() { _ = relayConn.Close() })
	return relayConn
}
