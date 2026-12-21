package proxy_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/services"
	"go.temporal.io/proxy/pkg/testutil"
)

func TestUnaryErrorStage(t *testing.T) {
	t.Parallel()

	const method = "/" + services.WorkflowService + "/PollWorkflowTaskQueue"
	internal := status.Error(codes.Internal, "same status from either hop")
	for _, tt := range []struct {
		stage  string
		conn   testutil.ClientConn
		stream testutil.ServerStream
		code   codes.Code
	}{
		{stage: "receive_request", stream: testutil.ServerStream{RecvErr: io.EOF}, code: codes.Internal},
		{stage: "invoke", conn: testutil.ClientConn{InvokeErr: internal}, code: codes.Internal},
		{stage: "relay_header", conn: testutil.ClientConn{Header: metadata.Pairs("x-result", "empty")}, stream: testutil.ServerStream{HeaderErr: internal}, code: codes.Internal},
		{stage: "send_response", stream: testutil.ServerStream{SendErr: context.DeadlineExceeded}, code: codes.DeadlineExceeded},
		{stage: "invoke", conn: testutil.ClientConn{InvokeErr: status.Error(codes.Code(1234), "nonstandard")}, code: codes.Code(1234)},
	} {
		t.Run(tt.stage+"/"+tt.code.String(), func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			factory := metrics.New("test", promauto.With(reg))
			reporter := proxy.NewForwardingReporter(factory.ForSubsystem("forwarding"), metrics.MetadataLabels{})
			fw, err := proxy.NewForwarder(&tt.conn, proxy.WithForwardingReporter(reporter.ForUpstream("cloud")))
			require.NoError(t, err)
			stream := testutil.ServerTransportStream{FullMethodName: method}
			tt.stream.Ctx = grpc.NewContextWithServerTransportStream(t.Context(), stream)

			err = fw.Handle(nil, tt.stream)
			require.Error(t, err)
			if tt.conn.InvokeErr != nil {
				require.Same(t, tt.conn.InvokeErr, err)
			} else {
				require.Equal(t, tt.code, status.Code(err))
			}

			require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
# HELP test_forwarding_unary_errors_total Unary forwarding errors by upstream, method, stage and gRPC status code.
# TYPE test_forwarding_unary_errors_total counter
test_forwarding_unary_errors_total{code="%s",method="%s",stage="%s",upstream="cloud"} 1
`, tt.code.String(), method, tt.stage))))
		})
	}
}

func TestUnaryErrorsExcludeNonUnaryDispatch(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	factory := metrics.New("test", promauto.With(reg))
	reporter := proxy.NewForwardingReporter(factory.ForSubsystem("forwarding"), metrics.MetadataLabels{})
	conn := &testutil.ClientConn{StreamErr: status.Error(codes.Unavailable, "stream unavailable")}
	fw, err := proxy.NewForwarder(conn, proxy.WithForwardingReporter(reporter.ForUpstream("cloud")))
	require.NoError(t, err)

	for method, want := range map[string]codes.Code{
		"/" + services.WorkflowService + "/NoSuchMethod":    codes.Unimplemented,
		"/" + services.Reflection + "/ServerReflectionInfo": codes.Unavailable,
	} {
		stream := testutil.ServerTransportStream{FullMethodName: method}
		ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
		require.Equal(t, want, status.Code(fw.Handle(nil, testutil.ServerStream{Ctx: ctx})), method)
	}

	n, err := promtest.GatherAndCount(reg, "test_forwarding_unary_errors_total")
	require.NoError(t, err)
	require.Zero(t, n)
}
