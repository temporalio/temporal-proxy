package server

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/test/bufconn"
)

func TestKeepaliveEnforcement(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lis := bufconn.Listen(1024 * 1024)
		t.Cleanup(func() { _ = lis.Close() })

		svr, err := New()
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		go func() { _ = svr.Serve(ctx, lis) }()
		t.Cleanup(func() { _ = svr.Stop(context.Background()) })

		conn, err := lis.DialContext(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		_, err = conn.Write([]byte(http2.ClientPreface))
		require.NoError(t, err)

		framer := http2.NewFramer(conn, conn)
		require.NoError(t, framer.WriteSettings())

		var acks int
		var goAway *http2.GoAwayFrame
		go func() {
			for {
				f, err := framer.ReadFrame()
				if err != nil {
					return
				}
				switch f := f.(type) {
				case *http2.GoAwayFrame:
					goAway = f
				case *http2.PingFrame:
					if f.IsAck() {
						acks++
					}
				}
			}
		}()

		// Ping with no call open, at the interval Temporal SDKs use, which gRPC's
		// own default answers with a GOAWAY.
		for i := range 5 {
			require.NoError(t, framer.WritePing(false, [8]byte{byte(i)}))
			synctest.Wait()
			require.Nil(t, goAway, "GOAWAY after ping %d", i+1)
			require.Equal(t, i+1, acks)
			time.Sleep(30 * time.Second)
		}
	})
}

func TestNewDefaultsKeepaliveEnforcement(t *testing.T) {
	t.Parallel()

	// Options apply after New sets its defaults, so this one sees them.
	var got keepalive.EnforcementPolicy
	_, err := New(optFunc(func(o *options) { got = o.keepalive }))
	require.NoError(t, err)

	// Temporal SDKs ping every 30s, including while no call is open.
	require.Equal(t, keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}, got)
}
