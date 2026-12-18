package server_test

import (
	"sync"
	"testing"
	"time"

	goprom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/internal/server"
	"go.temporal.io/proxy/internal/transport/meta"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

const statusLogMessage = "RPC ended with non-OK status"

func TestStatusLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    string
		code      codes.Code
		wantLevel logger.Level
		wantLabel string
	}{
		{"canceled is debug", "/svc/Fail", codes.Canceled, logger.LevelDebug, "/svc/Fail"},
		{"unknown warns", "/svc/Fail", codes.Unknown, logger.LevelWarn, "/svc/Fail"},
		{"invalid argument is info", "/svc/Fail", codes.InvalidArgument, logger.LevelInfo, "/svc/Fail"},
		{"deadline exceeded is debug", "/svc/Fail", codes.DeadlineExceeded, logger.LevelDebug, "/svc/Fail"},
		{"not found is debug", "/svc/Fail", codes.NotFound, logger.LevelDebug, "/svc/Fail"},
		{"already exists is debug", "/svc/Fail", codes.AlreadyExists, logger.LevelDebug, "/svc/Fail"},
		{"permission denied is info", "/svc/Fail", codes.PermissionDenied, logger.LevelInfo, "/svc/Fail"},
		{"resource exhausted warns", "/svc/Fail", codes.ResourceExhausted, logger.LevelWarn, "/svc/Fail"},
		{"failed precondition is info", "/svc/Fail", codes.FailedPrecondition, logger.LevelInfo, "/svc/Fail"},
		{"aborted is info", "/svc/Fail", codes.Aborted, logger.LevelInfo, "/svc/Fail"},
		{"out of range is info", "/svc/Fail", codes.OutOfRange, logger.LevelInfo, "/svc/Fail"},
		{"unimplemented is info", "/svc/Fail", codes.Unimplemented, logger.LevelInfo, "/svc/Fail"},
		{"internal warns", "/svc/Fail", codes.Internal, logger.LevelWarn, "/svc/Fail"},
		{"unavailable warns", "/svc/Fail", codes.Unavailable, logger.LevelWarn, "/svc/Fail"},
		{"data loss warns", "/svc/Fail", codes.DataLoss, logger.LevelWarn, "/svc/Fail"},
		{"unauthenticated is info", "/svc/Fail", codes.Unauthenticated, logger.LevelInfo, "/svc/Fail"},
		{"unknown path is labeled unknown", "/attacker/chosen", codes.ResourceExhausted, logger.LevelWarn, server.MethodUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := logger.NewTestLogger()
			r, reg := newTestReporter(t, metrics.MetadataLabels{})
			interceptor := r.StreamInterceptor(server.WithStatusLog(log))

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
			require.NotContains(t, tags, "suppressed")

			require.InDelta(t, 1, requestCount(t, reg, tt.wantLabel, tt.code), 0, "the metric must be recorded too")
		})
	}

	t.Run("OK is not logged", func(t *testing.T) {
		t.Parallel()

		log := logger.NewTestLogger()
		r, _ := newTestReporter(t, metrics.MetadataLabels{})
		interceptor := r.StreamInterceptor(server.WithStatusLog(log))

		handler := func(any, grpc.ServerStream) error { return nil }
		info := &grpc.StreamServerInfo{FullMethod: "/svc/Ok"}

		require.NoError(t, interceptor(nil, &fakeStream{ctx: t.Context()}, info, handler))
		require.False(t, log.Contains(statusLogMessage))
	})
}

func TestStatusLogSkipsWhatTheProxyLogged(t *testing.T) {
	t.Parallel()

	rejection := rpc.Reject(codes.Unauthenticated, "invalid credentials", "static token: value mismatch")

	tests := []struct {
		name      string
		ctx       func(t *testing.T) *fakeStream
		err       error
		wantLevel logger.Level
		wantLog   bool
	}{
		{
			name: "rejection is skipped",
			ctx:  func(t *testing.T) *fakeStream { return &fakeStream{ctx: t.Context()} },
			err:  rejection,
		},
		{
			name: "permission denied rejection is skipped",
			ctx:  func(t *testing.T) *fakeStream { return &fakeStream{ctx: t.Context()} },
			err:  rpc.Reject(codes.PermissionDenied, "forbidden", "namespace not allowed"),
		},
		{
			name: "loopback rejection is skipped",
			ctx:  func(t *testing.T) *fakeStream { return &fakeStream{ctx: meta.WithLoopback(t.Context())} },
			err:  rejection,
		},
		{
			name: "recovered panic is skipped",
			ctx:  func(t *testing.T) *fakeStream { return &fakeStream{ctx: t.Context()} },
			err:  rpc.NewPanicError("boom"),
		},
		{
			name:      "upstream unauthenticated is logged",
			ctx:       func(t *testing.T) *fakeStream { return &fakeStream{ctx: t.Context()} },
			err:       status.Error(codes.Unauthenticated, "upstream refused the credential"),
			wantLevel: logger.LevelInfo,
			wantLog:   true,
		},
		{
			name:      "upstream permission denied is logged",
			ctx:       func(t *testing.T) *fakeStream { return &fakeStream{ctx: t.Context()} },
			err:       status.Error(codes.PermissionDenied, "upstream refused the namespace"),
			wantLevel: logger.LevelInfo,
			wantLog:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := logger.NewTestLogger()
			r, reg := newTestReporter(t, metrics.MetadataLabels{})
			interceptor := r.StreamInterceptor(server.WithStatusLog(log))

			handler := func(any, grpc.ServerStream) error { return tt.err }
			info := &grpc.StreamServerInfo{FullMethod: "/svc/Fail"}

			err := interceptor(nil, tt.ctx(t), info, handler)
			require.Equal(t, status.Code(tt.err), status.Code(err))

			if tt.wantLog {
				require.Equal(t, 1, log.Count(tt.wantLevel, statusLogMessage))
			} else {
				require.False(t, log.Contains(statusLogMessage))
			}

			require.InDelta(t, 1, requestCount(t, reg, "/svc/Fail", status.Code(tt.err)), 0,
				"the metric must be recorded either way")
		})
	}
}

// entryLog records the tags of every entry, which [logger.TestLogger] cannot
// return past the first.
type entryLog struct {
	logger.Logger

	mu      sync.Mutex
	entries []map[string]any
}

func newEntryLog() *entryLog { return &entryLog{Logger: logger.NewNoopLogger()} }

func (l *entryLog) Enabled(logger.Level) bool { return true }

func (l *entryLog) Warn(_ string, tags ...tag.Tag) { l.record(tags) }

func (l *entryLog) record(tags []tag.Tag) {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry := make(map[string]any, len(tags))
	for _, tg := range tags {
		entry[tg.Key] = tg.Value
	}

	l.entries = append(l.entries, entry)
}

func (l *entryLog) snapshot() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]map[string]any(nil), l.entries...)
}

// fakeClock is a clock the test advances by hand.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

func TestStatusLogRateLimit(t *testing.T) {
	t.Parallel()

	const burst = 5

	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	log := newEntryLog()
	r, _ := newTestReporter(t, metrics.MetadataLabels{})
	interceptor := r.StreamInterceptor(server.WithStatusLog(log), server.WithStatusLogClock(clock.Now))

	call := func(method string, code codes.Code) {
		handler := func(any, grpc.ServerStream) error { return status.Error(code, "limit reached") }
		_ = interceptor(nil, &fakeStream{ctx: t.Context()}, &grpc.StreamServerInfo{FullMethod: method}, handler)
	}

	for range burst + 3 {
		call("/svc/Fail", codes.ResourceExhausted)
	}

	entries := log.snapshot()
	require.Len(t, entries, burst, "only the burst is logged")

	for _, e := range entries {
		require.NotContains(t, e, "suppressed")
	}

	// Another code and another method each have their own budget.
	call("/svc/Fail", codes.Unavailable)
	call("/svc/Other", codes.ResourceExhausted)
	require.Len(t, log.snapshot(), burst+2)

	// One second refills one token; the next entry reports what was dropped.
	clock.Advance(time.Second)
	call("/svc/Fail", codes.ResourceExhausted)

	entries = log.snapshot()
	require.Len(t, entries, burst+3)
	require.Equal(t, int64(3), entries[burst+2]["suppressed"])

	// The count restarts after it is reported.
	clock.Advance(time.Second)
	call("/svc/Fail", codes.ResourceExhausted)

	entries = log.snapshot()
	require.Len(t, entries, burst+4)
	require.NotContains(t, entries[burst+3], "suppressed")
}

// requestCount returns requests_total for one method and code from the
// Reporter's registry, and fails the test when there is no such series.
func requestCount(t *testing.T, reg *goprom.Registry, method string, code codes.Code) float64 {
	t.Helper()

	mfs, err := reg.Gather()
	require.NoError(t, err)

	for _, mf := range mfs {
		if mf.GetName() != "tmprl_proxy_server_requests_total" {
			continue
		}

		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["method"] == method && labels["code"] == code.String() {
				return m.GetCounter().GetValue()
			}
		}
	}

	t.Fatalf("no requests_total series for %s %s", method, code)

	return 0
}
