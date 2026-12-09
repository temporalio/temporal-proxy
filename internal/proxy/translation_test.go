package proxy

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/errordetails/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"

	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/protoutil"
)

type (
	// namespaceCheckingService is a fake WorkflowService upstream that rejects
	// any request whose namespace is not the expected translated value.
	namespaceCheckingService struct {
		workflowservice.UnimplementedWorkflowServiceServer
		want string
	}

	// fakeClientStream is a ClientStream whose RecvMsg yields a fixed message.
	fakeClientStream struct {
		grpc.ClientStream
		recv proto.Message
	}
)

func TestUnaryClientInterceptorTranslatesBothDirections(t *testing.T) {
	t.Parallel()

	tr := newNSTranslation(protoutil.NewTranslator(protoregistry.GlobalFiles), mustRules(t, "remote-", "", nil))

	req := &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns"}
	reply := &workflowservice.DescribeNamespaceResponse{}

	invoker := func(_ context.Context, _ string, gotReq, gotReply any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		// The request was translated local to remote before invocation.
		require.Equal(t, "remote-ns", gotReq.(*workflowservice.StartWorkflowExecutionRequest).Namespace)
		// Simulate the upstream returning a remote namespace name in the reply.
		gotReply.(*workflowservice.DescribeNamespaceResponse).NamespaceInfo = namespaceInfo("remote-back")
		return nil
	}

	err := tr.unary(t.Context(), "/svc/Method", req, reply, nil, invoker)
	require.NoError(t, err)
	require.Equal(t, "back", reply.NamespaceInfo.Name)
}

// TestTranslationRepliesMapOwnWireNameToLocal pins the collision rule: with
// suffix .acct and override a -> x.acct, both a and x go out as x.acct, so a
// reply naming x.acct must come back as the request's own local name. Consulting
// the rules first fails the "x" rows; ignoring the identity's Local fails them
// too; applying the identity to other names fails "other names".
func TestTranslationRepliesMapOwnWireNameToLocal(t *testing.T) {
	t.Parallel()

	rules := mustRules(t, "", ".acct", []namespace.Override{{Local: "a", Remote: "x.acct"}})

	cases := []struct {
		name  string
		id    *namespace.Identity
		reply string
		want  string
	}{
		{name: "x", id: &namespace.Identity{Local: "x", Wire: "x.acct"}, reply: "x.acct", want: "x"},
		{name: "a", id: &namespace.Identity{Local: "a", Wire: "x.acct"}, reply: "x.acct", want: "a"},
		{name: "no identity", reply: "x.acct", want: "a"},
		{name: "other names", id: &namespace.Identity{Local: "x", Wire: "x.acct"}, reply: "billing.acct", want: "billing"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			if tc.id != nil {
				ctx = namespace.With(ctx, tc.id)
			}

			tr := newNSTranslation(protoutil.NewTranslator(protoregistry.GlobalFiles), rules)

			reply := &workflowservice.DescribeNamespaceResponse{}
			invoker := func(_ context.Context, _ string, _, got any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				got.(*workflowservice.DescribeNamespaceResponse).NamespaceInfo = namespaceInfo(tc.reply)
				return nil
			}
			require.NoError(t, tr.unary(ctx, "/svc/Method", &workflowservice.DescribeNamespaceRequest{}, reply, nil, invoker))
			require.Equal(t, tc.want, reply.NamespaceInfo.Name, "unary")

			fake := &fakeClientStream{recv: &workflowservice.DescribeNamespaceResponse{NamespaceInfo: namespaceInfo(tc.reply)}}
			streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
				return fake, nil
			}
			cs, err := tr.stream(ctx, &grpc.StreamDesc{}, nil, "/svc/Stream", streamer)
			require.NoError(t, err)

			got := &workflowservice.DescribeNamespaceResponse{}
			require.NoError(t, cs.RecvMsg(got))
			require.Equal(t, tc.want, got.NamespaceInfo.Name, "stream")
		})
	}
}

func TestStreamClientInterceptorTranslatesSendAndRecv(t *testing.T) {
	t.Parallel()

	tr := newNSTranslation(protoutil.NewTranslator(protoregistry.GlobalFiles), mustRules(t, "remote-", "", nil))
	fake := &fakeClientStream{}
	streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return fake, nil
	}

	cs, err := tr.stream(t.Context(), &grpc.StreamDesc{}, nil, "/svc/Stream", streamer)
	require.NoError(t, err)

	sent := &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns"}
	require.NoError(t, cs.SendMsg(sent))
	require.Equal(t, "remote-ns", sent.Namespace)

	fake.recv = &workflowservice.DescribeNamespaceResponse{NamespaceInfo: namespaceInfo("remote-back")}
	got := &workflowservice.DescribeNamespaceResponse{}
	require.NoError(t, cs.RecvMsg(got))
	require.Equal(t, "back", got.NamespaceInfo.Name)
}

func TestTranslateStatusErrorRewritesDetailNamespace(t *testing.T) {
	t.Parallel()

	st, err := status.New(codes.NotFound, "namespace not found").
		WithDetails(&errordetails.NamespaceNotFoundFailure{Namespace: "remote-ns"})
	require.NoError(t, err)

	tr := protoutil.NewTranslator(protoregistry.GlobalFiles)
	out := translateStatusError(tr, st.Err(), local)

	outSt, ok := status.FromError(out)
	require.True(t, ok)
	require.Equal(t, "namespace not found", outSt.Message(), "free-text message is unchanged")
	details := outSt.Details()
	require.Len(t, details, 1)
	failure, ok := details[0].(*errordetails.NamespaceNotFoundFailure)
	require.True(t, ok)
	require.Equal(t, "local-remote-ns", failure.Namespace)
}

func TestTranslateStatusErrorPassthroughForNonStatus(t *testing.T) {
	t.Parallel()

	tr := protoutil.NewTranslator(protoregistry.GlobalFiles)
	plain := errors.New("boom")
	require.Equal(t, plain, translateStatusError(tr, plain, local))
}

func TestTranslateStatusErrorNilIsNil(t *testing.T) {
	t.Parallel()

	tr := protoutil.NewTranslator(protoregistry.GlobalFiles)
	require.NoError(t, translateStatusError(tr, nil, local))
}

func TestOutboundNamespaceTranslation(t *testing.T) {
	t.Parallel()

	// Fake upstream frontend on a TCP port. It rejects any request whose
	// namespace is not the translated "remote-local", so a successful call is
	// itself proof that translation happened, with no shared state read from the
	// test goroutine.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	upstream := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(upstream, &namespaceCheckingService{want: "remote-local"})
	go func() { _ = upstream.Serve(lis) }()
	t.Cleanup(upstream.Stop)

	// Dial the fake upstream directly, wrapping "local" -> "remote-local"; this
	// mirrors how fx folds TranslationDialOptions into a plan's dial options
	// before the pool dials them.
	translator := protoutil.NewTranslator(protoregistry.GlobalFiles)
	dialOpts := append(
		[]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
		TranslationDialOptions(translator, mustRules(t, "remote-", "", nil))...,
	)
	cc, err := grpc.NewClient(lis.Addr().String(), dialOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	fw, err := NewForwarder(cc)
	require.NoError(t, err)

	proxyLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	svr := grpc.NewServer(grpc.UnknownServiceHandler(fw.Handle))
	go func() { _ = svr.Serve(proxyLis) }()
	t.Cleanup(svr.Stop)

	conn, err := grpc.NewClient(proxyLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	ctx := t.Context()

	client := workflowservice.NewWorkflowServiceClient(conn)

	require.Eventually(t, func() bool {
		_, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{Namespace: "local"})
		return err == nil
	}, 3*time.Second, 20*time.Millisecond, "upstream should observe the translated namespace")
}

func (s *namespaceCheckingService) StartWorkflowExecution(
	_ context.Context, req *workflowservice.StartWorkflowExecutionRequest,
) (*workflowservice.StartWorkflowExecutionResponse, error) {
	if req.Namespace != s.want {
		return nil, status.Errorf(codes.InvalidArgument, "namespace = %q, want %q", req.Namespace, s.want)
	}

	return &workflowservice.StartWorkflowExecutionResponse{}, nil
}

func (f *fakeClientStream) SendMsg(any) error { return nil }

func (f *fakeClientStream) RecvMsg(m any) error {
	proto.Merge(m.(proto.Message), f.recv)
	return nil
}

func local(s string) string { return "local-" + s }

func namespaceInfo(name string) *namespacepb.NamespaceInfo {
	return &namespacepb.NamespaceInfo{Name: name}
}
