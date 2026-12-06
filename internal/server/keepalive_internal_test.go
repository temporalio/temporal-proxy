package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/test/bufconn"
)

func TestKeepaliveEnforcement(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		policy keepalive.EnforcementPolicy
		pings  int
		every  time.Duration
		goAway bool
	}{
		{
			// The zero policy is gRPC's own default, which the gateway had before:
			// on a connection with no open call it allows one ping every two hours.
			name:   "gRPC default refuses pings without a call",
			policy: keepalive.EnforcementPolicy{},
			pings:  5,
			every:  20 * time.Millisecond,
			goAway: true,
		},
		{
			name:   "pings without a call are admitted at MinTime",
			policy: keepalive.EnforcementPolicy{MinTime: 10 * time.Millisecond, PermitWithoutStream: true},
			pings:  5,
			every:  20 * time.Millisecond,
			goAway: false,
		},
		{
			name:   "default refuses pings faster than MinTime",
			policy: defaultKeepaliveEnforcement,
			pings:  5,
			every:  0,
			goAway: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			lis := bufconn.Listen(1024 * 1024)
			t.Cleanup(func() { _ = lis.Close() })

			svr, err := New(optFunc(func(o *options) { o.keepalive = tc.policy }))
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

			// The reader reports a GOAWAY, or the connection's end, on goAways,
			// and counts ping acks on acks.
			goAways := make(chan http2.ErrCode, 1)
			acks := make(chan struct{}, tc.pings)
			go func() {
				for {
					f, err := framer.ReadFrame()
					if err != nil {
						close(goAways)
						return
					}
					switch f := f.(type) {
					case *http2.GoAwayFrame:
						goAways <- f.ErrCode
						return
					case *http2.PingFrame:
						if f.IsAck() {
							acks <- struct{}{}
						}
					}
				}
			}()

			if tc.goAway {
				for i := range tc.pings {
					if i > 0 {
						time.Sleep(tc.every)
					}
					require.NoError(t, framer.WritePing(false, [8]byte{byte(i)}))
				}

				select {
				case code, ok := <-goAways:
					require.True(t, ok, "connection closed without a GOAWAY")
					require.Equal(t, http2.ErrCodeEnhanceYourCalm, code)
				case <-time.After(5 * time.Second):
					t.Fatal("no GOAWAY after excess pings")
				}

				return
			}

			// gRPC times each ping when it reads it, so each interval starts at the
			// previous ping's ack rather than at its write.
			for i := range tc.pings {
				require.NoError(t, framer.WritePing(false, [8]byte{byte(i)}))
				select {
				case <-acks:
				case code, ok := <-goAways:
					t.Fatalf("connection ended before every ping was acknowledged (GOAWAY %v, received %v)", code, ok)
				case <-time.After(5 * time.Second):
					t.Fatal("ping not acknowledged")
				}
				time.Sleep(tc.every)
			}

			select {
			case code, ok := <-goAways:
				t.Fatalf("connection ended after admitted pings (GOAWAY %v, received %v)", code, ok)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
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
