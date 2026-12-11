package authz_fine_grained

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.temporal.io/proxy/pkg/api/auth/v1"
	"go.temporal.io/proxy/pkg/ext"
	"go.temporal.io/proxy/pkg/logger"
)

// call is one request to the server, as the proxy sends it: the target the proxy
// resolved from the first message, and the key the caller presented.
func call(method string, t *auth.Target, key string) *auth.AuthRequest {
	if t == nil {
		t = &auth.Target{}
	}

	t.FullName = method

	req := &auth.AuthRequest{Target: t}
	if key != "" {
		req.Credentials = []*auth.Credential{{Header: credentialHeader, Values: []string{"Bearer " + key}}}
	}

	return req
}

// startServer serves an authorizer using authn on a free port and returns a
// client for it and what it logged. The server logs the JSON lines it prints
// when run, to the test's output as well, so a failing run shows what was logged.
// It stops, and must stop cleanly, when the test ends.
func startServer(t *testing.T, authn Authenticator) (auth.AuthServiceClient, *logs) {
	t.Helper()

	out := &logs{}
	log := logger.NewZeroLogger(io.MultiWriter(testWriter{t}, out), logger.LevelDebug)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	// Not the test's context: that is cancelled before cleanups run, and the
	// cleanup is what waits for the server to stop.
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	served := make(chan error, 1)

	go func() {
		served <- ext.Serve(ctx,
			ext.WithListener(lis),
			ext.WithAuth(FineGrainedAuthorizer(authn, log)),
			ext.WithLogger(log),
		)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()

		cancel()
		require.NoError(t, <-served, "the server must stop cleanly")
	})

	return auth.NewAuthServiceClient(conn), out
}

// logs is what the server wrote, as the JSON lines it prints when run. It is
// written to by the server's goroutines and read by the test, so it is guarded.
type logs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.Write(p)
}

// String is everything logged so far, for asserting that something never
// appears in it.
func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.String()
}

// find returns the fields of every entry logged at level, such as "info", with
// message msg.
func (l *logs) find(t *testing.T, level, msg string) []map[string]any {
	t.Helper()

	var found []map[string]any

	for line := range strings.SplitSeq(l.String(), "\n") {
		if line == "" {
			continue
		}

		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry), line)

		if entry["level"] == level && entry["message"] == msg {
			found = append(found, entry)
		}
	}

	return found
}

// testWriter writes each line to the test's log, which go test shows with -v and
// whenever the test fails, under the case that wrote it.
type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Helper()
	w.t.Log(strings.TrimRight(string(p), "\n"))

	return len(p), nil
}
