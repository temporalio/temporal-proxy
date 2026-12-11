package auth_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/api"
	"go.temporal.io/proxy/internal/auth"
	"go.temporal.io/proxy/internal/transport/meta"
	authv1 "go.temporal.io/proxy/pkg/api/auth/v1"
	"go.temporal.io/proxy/pkg/logger"
)

type (
	// httpFakeAuth records what it was asked and rejects when err is set.
	httpFakeAuth struct {
		err    error
		secure []string
		target meta.Target
		md     metadata.MD
	}

	// capture records the request the wrapped handler received.
	capture struct {
		req *http.Request
	}

	// allowingAuthServer is a real AuthService implementation that admits every
	// caller and records the metadata the last call arrived with.
	allowingAuthServer struct {
		authv1.UnimplementedAuthServiceServer

		mu sync.Mutex
		md metadata.MD
	}
)

func TestHTTPMiddlewareAdmits(t *testing.T) {
	t.Parallel()

	a := &httpFakeAuth{secure: []string{"authorization"}}
	next := &capture{}
	mw := auth.HTTPMiddleware(a, meta.HTTPGroupCodecServer,
		func(*http.Request) string { return "payments" }, logger.NewNoopLogger())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/payments/decode", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	req.Header.Set("X-Caller", "ui")

	rec := httptest.NewRecorder()
	mw(next).ServeHTTP(rec, req)

	require.Equal(t, http.StatusNoContent, rec.Code)

	want := meta.Target{
		Namespace: "payments",
		HTTP:      &meta.HTTPTarget{Group: meta.HTTPGroupCodecServer, Method: "POST", Path: "/payments/decode"},
	}
	require.Equal(t, want, a.target)
	require.Equal(t, []string{"Bearer s3cret"}, a.md.Get("authorization"))

	t.Run("the next handler sees the target", func(t *testing.T) {
		t.Parallel()

		require.Equal(t, want, meta.TargetFrom(next.req.Context()))
	})

	t.Run("secure headers are removed regardless of case", func(t *testing.T) {
		t.Parallel()

		require.Empty(t, next.req.Header.Values("Authorization"))
		require.Equal(t, "ui", next.req.Header.Get("X-Caller"))
	})

	t.Run("the original request is untouched", func(t *testing.T) {
		t.Parallel()

		require.Equal(t, "Bearer s3cret", req.Header.Get("Authorization"))
		require.Equal(t, meta.Target{}, meta.TargetFrom(req.Context()))
	})
}

func TestHTTPMiddlewareWithholdsTransportHeaders(t *testing.T) {
	t.Parallel()

	a := &httpFakeAuth{}
	next := &capture{}
	mw := auth.HTTPMiddleware(a, meta.HTTPGroupCodecServer,
		func(*http.Request) string { return "" }, logger.NewNoopLogger())

	transport := map[string]string{
		"Content-Length":    "15",
		"Connection":        "keep-alive",
		"Keep-Alive":        "timeout=5",
		"Proxy-Connection":  "keep-alive",
		"Transfer-Encoding": "chunked",
		"Upgrade":           "websocket",
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/decode", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	req.Header.Set("X-Caller", "ui")
	for k, v := range transport {
		req.Header.Set(k, v)
	}

	rec := httptest.NewRecorder()
	mw(next).ServeHTTP(rec, req)

	require.Equal(t, http.StatusNoContent, rec.Code)

	for k := range transport {
		require.Empty(t, a.md.Get(k), "%s describes the inbound connection, not the caller", k)
	}

	require.Equal(t, []string{"Bearer s3cret"}, a.md.Get("authorization"))
	require.Equal(t, []string{"ui"}, a.md.Get("x-caller"))

	t.Run("the next handler still sees them", func(t *testing.T) {
		t.Parallel()

		// Only the authenticator's view is narrowed. The route still needs to
		// know how its own body is framed.
		for k, v := range transport {
			require.Equal(t, v, next.req.Header.Get(k))
		}
	})
}

func TestHTTPMiddlewareAdmitsThroughExternalAuth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header string
		value  string
	}{
		{name: "a body with a content length"},
		{name: "a connection header", header: "Connection", value: "keep-alive"},
		{name: "a keep-alive header", header: "Keep-Alive", value: "timeout=5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := &allowingAuthServer{}
			a := api.NewAuth(dialAuthServerOverNetHTTP(t, srv), []string{"authorization"})

			// A real listener and client rather than a recorder, so the request
			// carries the headers an HTTP/1.1 client adds by itself, Content-Length
			// among them.
			front := httptest.NewServer(auth.HTTPMiddleware(a, meta.HTTPGroupCodecServer,
				func(*http.Request) string { return "" }, logger.NewNoopLogger())(&capture{}))
			t.Cleanup(front.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, front.URL+"/decode",
				strings.NewReader(`{"payloads":[]}`))
			require.NoError(t, err)
			req.Header.Set("Authorization", "Bearer s3cret")
			req.Header.Set("X-Caller", "ui")
			if tt.header != "" {
				req.Header.Set(tt.header, tt.value)
			}

			resp, err := front.Client().Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			require.Equal(t, http.StatusNoContent, resp.StatusCode)
			require.Equal(t, []string{"ui"}, srv.metadata().Get("x-caller"),
				"the caller's own metadata still reaches the extension server")
		})
	}
}

func TestHTTPMiddlewareRejects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "unauthenticated", err: status.Error(codes.Unauthenticated, "no"), want: http.StatusUnauthorized},
		{name: "permission denied", err: status.Error(codes.PermissionDenied, "no"), want: http.StatusForbidden},
		{name: "unavailable", err: status.Error(codes.Unavailable, "down"), want: http.StatusServiceUnavailable},
		{name: "deadline", err: status.Error(codes.DeadlineExceeded, "slow"), want: http.StatusServiceUnavailable},
		{name: "plain error", err: fmt.Errorf("bad token"), want: http.StatusUnauthorized},
		{name: "internal", err: status.Error(codes.Internal, "broken"), want: http.StatusUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			next := &capture{}
			mw := auth.HTTPMiddleware(&httpFakeAuth{err: tt.err}, meta.HTTPGroupCodecServer,
				func(*http.Request) string { return "" }, logger.NewNoopLogger())

			rec := httptest.NewRecorder()
			mw(next).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/decode", nil))

			require.Equal(t, tt.want, rec.Code)
			require.Nil(t, next.req, "a rejected request must not reach the next handler")
			require.NotContains(t, rec.Body.String(), status.Convert(tt.err).Message(),
				"the reason stays server-side")
		})
	}
}

func TestHTTPMiddlewareRejectionStatusOverride(t *testing.T) {
	t.Parallel()

	mw := auth.HTTPMiddleware(&httpFakeAuth{err: status.Error(codes.Unavailable, "down")},
		meta.HTTPGroupCodecServer, func(*http.Request) string { return "" }, logger.NewNoopLogger(),
		auth.WithRejectionStatus(func(codes.Code) int { return http.StatusTeapot }))

	rec := httptest.NewRecorder()
	mw(&capture{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/decode", nil))

	require.Equal(t, http.StatusTeapot, rec.Code)
}

func TestHTTPMiddlewareLogsWithoutTheCredential(t *testing.T) {
	t.Parallel()

	log := logger.NewTestLogger()
	mw := auth.HTTPMiddleware(&httpFakeAuth{err: status.Error(codes.Unauthenticated, "token expired")},
		meta.HTTPGroupCodecServer, func(*http.Request) string { return "" }, log)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/decode", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	mw(&capture{}).ServeHTTP(httptest.NewRecorder(), req)

	tags := log.TagsOf(logger.LevelWarn, "inbound authentication rejected")
	require.NotEmpty(t, tags)
	require.Equal(t, "codecServer", tags["group"])
	for k, v := range tags {
		require.NotContains(t, fmt.Sprint(v), "s3cret", "tag %q leaked the credential", k)
	}
}

func TestHTTPMiddlewareRequiresAGroup(t *testing.T) {
	t.Parallel()

	require.Panics(t, func() {
		auth.HTTPMiddleware(&httpFakeAuth{}, meta.HTTPGroupUnspecified,
			func(*http.Request) string { return "" }, logger.NewNoopLogger())
	})
}

// dialAuthServerOverNetHTTP serves srv through net/http's HTTP/2 server instead
// of grpc-go's own transport, and returns a connection to it. net/http holds a
// request to the HTTP/2 rules grpc-go's transport lets pass: a Content-Length
// that disagrees with the body and every connection-specific header are refused
// before the handler runs. That makes it a stand-in for any extension
// server whose HTTP/2 stack is strict.
func dialAuthServerOverNetHTTP(t *testing.T, srv authv1.AuthServiceServer) *grpc.ClientConn {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gs := grpc.NewServer()
	authv1.RegisterAuthServiceServer(gs, srv)

	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)

	hs := &http.Server{Handler: gs, Protocols: protocols, ReadHeaderTimeout: time.Minute}

	go func() { _ = hs.Serve(lis) }()
	t.Cleanup(func() { _ = hs.Close() })

	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	return cc
}

func (s *allowingAuthServer) Auth(ctx context.Context, _ *authv1.AuthRequest) (*authv1.AuthResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()

	s.md = md

	return &authv1.AuthResponse{Decision: authv1.AuthResponse_DECISION_ALLOW}, nil
}

func (s *allowingAuthServer) metadata() metadata.MD {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.md
}

func (f *httpFakeAuth) Authenticate(_ context.Context, target meta.Target, md metadata.MD) error {
	f.target, f.md = target, md

	return f.err
}

func (f *httpFakeAuth) SecureHeaders() []string { return f.secure }

func (c *capture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.req = r
	w.WriteHeader(http.StatusNoContent)
}
