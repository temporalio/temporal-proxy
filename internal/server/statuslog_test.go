package server_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/server"
	"go.temporal.io/proxy/pkg/logger"
)

const statusLogMessage = "RPC ended with non-OK status"

func TestStatusLogInterceptor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    string
		code      codes.Code
		wantLevel logger.Level
		wantLabel string
	}{
		{"resource exhausted warns", "/svc/Fail", codes.ResourceExhausted, logger.LevelWarn, "/svc/Fail"},
		{"unavailable warns", "/svc/Fail", codes.Unavailable, logger.LevelWarn, "/svc/Fail"},
		{"permission denied is info", "/svc/Fail", codes.PermissionDenied, logger.LevelInfo, "/svc/Fail"},
		{"invalid argument is info", "/svc/Fail", codes.InvalidArgument, logger.LevelInfo, "/svc/Fail"},
		{"deadline exceeded is debug", "/svc/Fail", codes.DeadlineExceeded, logger.LevelDebug, "/svc/Fail"},
		{"canceled is debug", "/svc/Fail", codes.Canceled, logger.LevelDebug, "/svc/Fail"},
		{"not found is debug", "/svc/Fail", codes.NotFound, logger.LevelDebug, "/svc/Fail"},
		{"unknown path is labeled unknown", "/attacker/chosen", codes.ResourceExhausted, logger.LevelWarn, server.MethodUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r, _ := newTestReporter(t, metrics.MetadataLabels{})
			log := logger.NewTestLogger()
			interceptor := r.StatusLogInterceptor(log)

			handler := func(any, grpc.ServerStream) error { return status.Error(tt.code, "limit reached") }
			info := &grpc.StreamServerInfo{FullMethod: tt.method}

			err := interceptor(nil, &fakeStream{ctx: t.Context()}, info, handler)
			require.Equal(t, tt.code, status.Code(err), "the interceptor must pass the error through")

			require.Equal(t, 1, log.Count(tt.wantLevel, statusLogMessage))

			tags := log.TagsOf(tt.wantLevel, statusLogMessage)
			require.Equal(t, tt.wantLabel, tags["method"])
			require.Equal(t, tt.code.String(), tags["code"])
			require.Equal(t, "limit reached", tags["status_message"])
			require.Contains(t, tags, "duration")
		})
	}

	t.Run("OK is not logged", func(t *testing.T) {
		t.Parallel()

		r, _ := newTestReporter(t, metrics.MetadataLabels{})
		log := logger.NewTestLogger()
		interceptor := r.StatusLogInterceptor(log)

		handler := func(any, grpc.ServerStream) error { return nil }
		info := &grpc.StreamServerInfo{FullMethod: "/svc/Ok"}

		require.NoError(t, interceptor(nil, &fakeStream{ctx: t.Context()}, info, handler))
		require.False(t, log.Contains(statusLogMessage))
	})
}
