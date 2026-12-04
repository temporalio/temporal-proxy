package connect_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"go.temporal.io/proxy/internal/transport/connect"
)

type (
	fakeResolver struct {
		static      bool
		key, target string
		opts        []grpc.DialOption
		err         error
	}

	// flakyResolver is static and resolves cleanly exactly once, for
	// [connect.NewConn], then fails. It is the only way to reach the resolve
	// failure inside [connect.Conn.WaitReady], since a resolver that fails outright
	// never yields a Conn to call it on.
	flakyResolver struct {
		err   error
		calls int
	}
)

func TestStaticResolver(t *testing.T) {
	t.Parallel()

	r := connect.StaticResolver("host:7233", insecureOpt())
	require.True(t, r.IsStatic())

	key, target, opts, err := r.Resolve(t.Context())
	require.NoError(t, err)
	require.Equal(t, "host:7233", key, "cache key equals the address")
	require.Equal(t, "host:7233", target, "dial target equals the address")
	require.Len(t, opts, 1)
}

func TestNewConnEagerLoadsStatic(t *testing.T) {
	t.Parallel()

	pool := connect.NewPool()
	t.Cleanup(func() { _ = pool.Close() })

	_, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver("passthrough:///eager", insecureOpt()))
	require.NoError(t, err)

	// Eager load means the connection is already registered in the pool before
	// any request is made.
	conn, err := pool.Conn("passthrough:///eager")
	require.NoError(t, err)
	require.NotNil(t, conn)
}

func TestNewConnDoesNotDialDynamic(t *testing.T) {
	t.Parallel()

	calls := 0
	_, err := connect.NewConn(countingFactory(&calls, nil, nil), fakeResolver{static: false})
	require.NoError(t, err)
	require.Zero(t, calls, "a dynamic resolver must not dial at construction")
}

func TestNewConnStaticFactoryErrorFailsFast(t *testing.T) {
	t.Parallel()

	calls := 0
	boom := errors.New("boom")

	_, err := connect.NewConn(
		countingFactory(&calls, nil, boom),
		connect.StaticResolver("passthrough:///x", insecureOpt()),
	)
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to initialize connection")
	require.ErrorIs(t, err, boom)
	require.Equal(t, 1, calls)
}

func TestConnResolveErrorPropagates(t *testing.T) {
	t.Parallel()

	calls := 0
	boom := errors.New("resolve failed")

	c, err := connect.NewConn(countingFactory(&calls, nil, nil), fakeResolver{static: false, err: boom})
	require.NoError(t, err, "dynamic resolver is not resolved until a call is made")
	require.ErrorIs(t, c.Invoke(t.Context(), "/svc/Method", nil, nil), boom)

	_, streamErr := c.NewStream(t.Context(), &grpc.StreamDesc{}, "/svc/Method")
	require.ErrorIs(t, streamErr, boom)
	require.Zero(t, calls, "the factory is never reached when resolution fails")
}

func TestConnFactoryErrorPropagates(t *testing.T) {
	t.Parallel()

	calls := 0
	boom := errors.New("dial failed")

	c, err := connect.NewConn(
		countingFactory(&calls, nil, boom),
		fakeResolver{static: false, key: "k", target: "t"},
	)
	require.NoError(t, err)
	require.ErrorIs(t, c.Invoke(t.Context(), "/svc/Method", nil, nil), boom)

	_, streamErr := c.NewStream(t.Context(), &grpc.StreamDesc{}, "/svc/Method")
	require.ErrorIs(t, streamErr, boom)
	require.Equal(t, 2, calls, "both Invoke and NewStream resolve through the factory")
}

func TestConnWithConnectionsRoundRobins(t *testing.T) {
	t.Parallel()

	var keys []string
	boom := errors.New("recorded")
	factory := func(key, _ string, _ ...grpc.DialOption) (*grpc.ClientConn, error) {
		keys = append(keys, key)
		return nil, boom
	}

	c, err := connect.NewConn(factory, fakeResolver{key: "k", target: "t"}, connect.WithConnections(3))
	require.NoError(t, err)

	for range 4 {
		require.ErrorIs(t, c.Invoke(t.Context(), "/svc/Method", nil, nil), boom)
	}

	require.Equal(t, []string{"k#0", "k#1", "k#2", "k#0"}, keys)
}

func TestLeasedConnHoldsTheLeaseUntilTheCallFinishes(t *testing.T) {
	t.Parallel()

	addr := serveTCP(t)

	// leased returns a Conn whose factory counts the leases outstanding on one
	// real connection to addr.
	leased := func(t *testing.T) (*connect.Conn, *atomic.Int32) {
		t.Helper()

		cc, err := grpc.NewClient(addr, insecureOpt())
		require.NoError(t, err)
		t.Cleanup(func() { _ = cc.Close() })

		held := new(atomic.Int32)
		c, err := connect.NewLeasedConn(func(string, string, ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
			held.Add(1)
			return cc, func() { held.Add(-1) }, nil
		}, fakeResolver{key: "k", target: addr})
		require.NoError(t, err)

		return c, held
	}

	t.Run("unary", func(t *testing.T) {
		t.Parallel()

		c, held := leased(t)

		// OnFinish runs inside the call, so it sees the lease the call holds.
		during := int32(-1)
		err := c.Invoke(t.Context(), "/test.Service/Unary", &emptypb.Empty{}, &emptypb.Empty{},
			grpc.OnFinish(func(error) { during = held.Load() }))
		require.Equal(t, codes.Unimplemented, status.Code(err))

		require.Equal(t, int32(1), during)
		require.Zero(t, held.Load())
	})

	t.Run("stream", func(t *testing.T) {
		t.Parallel()

		c, held := leased(t)

		s, err := c.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, "/test.Service/Stream")
		require.NoError(t, err)
		require.Equal(t, int32(1), held.Load(), "an open stream holds its lease")

		// The server does not know the method, so the stream ends on the first
		// receive.
		require.Equal(t, codes.Unimplemented, status.Code(s.RecvMsg(&emptypb.Empty{})))
		require.Zero(t, held.Load())
	})

	t.Run("stream that fails to open", func(t *testing.T) {
		t.Parallel()

		c, held := leased(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := c.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/test.Service/Stream")
		require.Error(t, err)
		require.Zero(t, held.Load())
	})

	t.Run("stream an interceptor answers without opening", func(t *testing.T) {
		t.Parallel()

		// The interceptor never calls the streamer, so gRPC never runs OnFinish.
		shortCircuit := grpc.WithStreamInterceptor(func(
			ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			return nil, nil //nolint:nilnil // stands in for an interceptor that serves the stream itself
		})

		cc, err := grpc.NewClient(addr, insecureOpt(), shortCircuit)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cc.Close() })

		released := make(chan struct{})
		c, err := connect.NewLeasedConn(func(string, string, ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
			return cc, func() { close(released) }, nil
		}, fakeResolver{key: "k", target: addr})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		_, err = c.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/test.Service/Stream")
		require.NoError(t, err)

		cancel()

		select {
		case <-released:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the lease was not released once the call's context ended")
		}
	})
}

func TestNewConnRejectsEmptyPool(t *testing.T) {
	t.Parallel()

	calls := 0
	_, err := connect.NewConn(
		countingFactory(&calls, nil, nil),
		connect.StaticResolver("passthrough:///x", insecureOpt()),
		connect.WithConnections(0),
	)
	require.ErrorContains(t, err, "pool size must be at least 1, got 0")
	require.Zero(t, calls)
}

func TestConnWaitReady(t *testing.T) {
	t.Parallel()

	t.Run("opens a static connection", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		addr := serveTCP(t)
		c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(addr, insecureOpt()))
		require.NoError(t, err)

		cc, err := pool.Conn(addr)
		require.NoError(t, err)
		require.Equal(t, connectivity.Idle, cc.GetState(), "grpc.NewClient does not dial on its own")

		// Bounded so a connection that never leaves idle fails the test rather
		// than hanging it.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		require.NoError(t, c.WaitReady(ctx))
		require.Equal(t, connectivity.Ready, cc.GetState())
	})

	// Opening only the first connection, or creating them lazily, leaves the
	// others idle or missing and fails this.
	t.Run("opens every connection in a static pool", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		addr := serveTCP(t)
		c, err := connect.NewConn(
			pool.ConnOrCreate,
			connect.StaticResolver(addr, insecureOpt()),
			connect.WithConnections(3),
		)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		require.NoError(t, c.WaitReady(ctx))

		for i := range 3 {
			cc, err := pool.Conn(fmt.Sprintf("%s#%d", addr, i))
			require.NoError(t, err)
			require.Equal(t, connectivity.Ready, cc.GetState())
		}
	})

	t.Run("reports the target that never becomes ready", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		addr := deadAddr(t)
		c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(addr, insecureOpt()))
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		err = c.WaitReady(ctx)
		require.ErrorContains(t, err, addr)
		require.ErrorContains(t, err, "not ready")
		require.ErrorIs(t, err, context.DeadlineExceeded, "the context's cause is wrapped, not just described")
	})

	t.Run("reports a cancelled wait as cancelled", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(deadAddr(t), insecureOpt()))
		require.NoError(t, err)

		// fx cancels the start context when another hook fails, so a cancelled wait
		// must not be reported as having run out of time.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err = c.WaitReady(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("propagates a resolve failure", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("resolve failed")
		r := &flakyResolver{err: boom}

		c, err := connect.NewConn(func(string, string, ...grpc.DialOption) (*grpc.ClientConn, error) {
			return newConn(t), nil
		}, r)
		require.NoError(t, err)

		require.ErrorIs(t, c.WaitReady(t.Context()), boom)
	})

	t.Run("propagates a factory failure", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("dial failed")
		calls := 0

		// The factory has to succeed for NewConn and fail afterwards, since a
		// static Conn that could not be created never reaches WaitReady.
		c, err := connect.NewConn(func(string, string, ...grpc.DialOption) (*grpc.ClientConn, error) {
			if calls++; calls > 1 {
				return nil, boom
			}

			return newConn(t), nil
		}, connect.StaticResolver("passthrough:///x", insecureOpt()))
		require.NoError(t, err)

		require.ErrorIs(t, c.WaitReady(t.Context()), boom)
	})

	t.Run("does nothing for a dynamic connection", func(t *testing.T) {
		t.Parallel()

		// A dynamic Conn has no connection to open, so this must neither dial nor
		// resolve. t.Context has no deadline, so a regression that waits on
		// something hangs the test rather than passing quietly.
		calls := 0
		c, err := connect.NewConn(countingFactory(&calls, nil, nil), fakeResolver{static: false})
		require.NoError(t, err)

		require.NoError(t, c.WaitReady(t.Context()))
		require.Zero(t, calls)
	})

	t.Run("fails fast on a closed connection", func(t *testing.T) {
		t.Parallel()

		// A closed connection never changes state again, so without the shutdown
		// guard this would block until ctx expired.
		pool := connect.NewPool()

		addr := deadAddr(t)
		c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(addr, insecureOpt()))
		require.NoError(t, err)
		require.NoError(t, pool.Close())

		require.ErrorContains(t, c.WaitReady(t.Context()), addr+": connection is closed")
	})
}

func TestWaitReady(t *testing.T) {
	t.Parallel()

	t.Run("waits for every connection", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		conns := make([]*connect.Conn, 0, 3)
		for range 3 {
			c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(serveTCP(t), insecureOpt()))
			require.NoError(t, err)
			conns = append(conns, c)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, connect.WaitReady(ctx, conns...))
	})

	t.Run("reports every unreachable target", func(t *testing.T) {
		t.Parallel()

		pool := connect.NewPool()
		t.Cleanup(func() { require.NoError(t, pool.Close()) })

		alpha, bravo := deadAddr(t), deadAddr(t)
		conns := make([]*connect.Conn, 0, 2)
		for _, addr := range []string{alpha, bravo} {
			c, err := connect.NewConn(pool.ConnOrCreate, connect.StaticResolver(addr, insecureOpt()))
			require.NoError(t, err)
			conns = append(conns, c)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		// Both are named: one unreachable target does not mask another. They are
		// waited on concurrently, so a single deadline covers both.
		err := connect.WaitReady(ctx, conns...)
		require.ErrorContains(t, err, alpha)
		require.ErrorContains(t, err, bravo)
	})

	t.Run("returns nil with no connections", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, connect.WaitReady(t.Context()))
	})
}

func (f fakeResolver) IsStatic() bool { return f.static }

func (f fakeResolver) Resolve(context.Context) (string, string, []grpc.DialOption, error) {
	return f.key, f.target, f.opts, f.err
}

func (r *flakyResolver) IsStatic() bool { return true }

func (r *flakyResolver) Resolve(context.Context) (string, string, []grpc.DialOption, error) {
	if r.calls++; r.calls > 1 {
		return "", "", nil, r.err
	}

	return "key", "passthrough:///flaky", []grpc.DialOption{insecureOpt()}, nil
}

// countingFactory returns a ConnFactory that records how many times it is
// invoked and always yields conn/err.
func countingFactory(calls *int, conn *grpc.ClientConn, err error) connect.ConnFactory {
	return func(string, string, ...grpc.DialOption) (*grpc.ClientConn, error) {
		*calls++
		return conn, err
	}
}

func insecureOpt() grpc.DialOption {
	return grpc.WithTransportCredentials(insecure.NewCredentials())
}

// serveTCP starts a gRPC server on a loopback port and returns its address, so a
// connection to it can actually reach ready.
func serveTCP(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	svr := grpc.NewServer()
	go func() { _ = svr.Serve(lis) }()
	t.Cleanup(svr.Stop)

	return lis.Addr().String()
}

// deadAddr returns a loopback address with nothing behind it, by taking a port
// from the kernel and immediately giving it back.
func deadAddr(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	return addr
}
