package codecserver_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"go.temporal.io/proxy/internal/codecserver"
	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/transport/meta"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

type (
	// fakeCodecs records the namespace it was handed and marks the payload, so a
	// test can tell an encode from a decode without any real codec.
	fakeCodecs struct {
		namespaces []string
		labels     []string // labels it was handed, in call order
		err        error
		events     []string // budget opens and releases, decodes, and writes, in order
	}

	// eventWriter logs each write to the fake's events, so a test can see what
	// happened before the response was written and what after.
	eventWriter struct {
		http.ResponseWriter
		codecs *fakeCodecs
	}

	// fakeResolver resolves the names it holds and passes everything else
	// through as its own identity, as an Index does for a name no upstream claims.
	fakeResolver map[string]namespace.Identity

	// ambiguousResolver fails every name as ambiguous.
	ambiguousResolver struct{}

	// fakeAuth rejects when err is set, records the target it saw, and reports
	// secure as the headers it consumes.
	fakeAuth struct {
		err     error
		secure  []string
		targets []meta.Target
	}
)

func (f *fakeCodecs) Decode(_ context.Context, ns, label string, ps []*common.Payload) ([]*common.Payload, error) {
	f.events = append(f.events, "decode")
	return f.mark(ns, label, ps, "decoded:")
}

func (f *fakeCodecs) OpenDecode(ctx context.Context) (context.Context, func()) {
	f.events = append(f.events, "open")
	return ctx, func() { f.events = append(f.events, "release") }
}

func (f *fakeCodecs) Encode(_ context.Context, ns, label string, ps []*common.Payload) ([]*common.Payload, error) {
	f.events = append(f.events, "encode")
	return f.mark(ns, label, ps, "encoded:")
}

func (f *fakeCodecs) mark(ns, label string, ps []*common.Payload, prefix string) ([]*common.Payload, error) {
	f.namespaces = append(f.namespaces, ns)
	f.labels = append(f.labels, label)
	if f.err != nil {
		return nil, f.err
	}

	out := make([]*common.Payload, len(ps))
	for i, p := range ps {
		out[i] = &common.Payload{Metadata: p.Metadata, Data: append([]byte(prefix), p.Data...)}
	}

	return out, nil
}

func (w *eventWriter) Write(b []byte) (int, error) {
	w.codecs.events = append(w.codecs.events, "write")
	return w.ResponseWriter.Write(b)
}

func (f fakeResolver) Resolve(sent string) (namespace.Identity, error) {
	if id, ok := f[sent]; ok {
		return id, nil
	}

	return namespace.Identity{Local: sent, Wire: sent, Label: sent}, nil
}

func (ambiguousResolver) Resolve(sent string) (namespace.Identity, error) {
	return namespace.Identity{}, fmt.Errorf("%w: %q", namespace.ErrAmbiguous, sent)
}

func (f *fakeAuth) Authenticate(_ context.Context, target meta.Target, _ metadata.MD) error {
	f.targets = append(f.targets, target)

	return f.err
}

func (f *fakeAuth) SecureHeaders() []string { return f.secure }

func TestHandlerRoutes(t *testing.T) {
	t.Parallel()

	body := func(data ...string) string {
		ps := make([]*common.Payload, len(data))
		for i, d := range data {
			ps[i] = &common.Payload{
				Metadata: map[string][]byte{"encoding": []byte("json/plain")},
				Data:     []byte(d),
			}
		}

		out, err := protojson.Marshal(&common.Payloads{Payloads: ps})
		require.NoError(t, err)

		return string(out)
	}

	tests := []struct {
		name     string
		method   string
		path     string
		headers  map[string]string
		body     string
		wantCode int
		wantBody string   // substring, checked on error responses only
		wantData []string // decoded payload data, checked on success responses only
		wantNS   []string
	}{
		{
			name:     "decode via header namespace",
			method:   http.MethodPost,
			path:     "/decode",
			headers:  map[string]string{"Content-Type": "application/json", "X-Namespace": "payments.a8x72"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantData: []string{`decoded:"hi"`},
			wantNS:   []string{"payments"},
		},
		{
			name:     "decode via path namespace",
			method:   http.MethodPost,
			path:     "/payments.a8x72/decode",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantNS:   []string{"payments"},
		},
		{
			name:     "path namespace wins over the header",
			method:   http.MethodPost,
			path:     "/payments.a8x72/decode",
			headers:  map[string]string{"Content-Type": "application/json", "X-Namespace": "other"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantNS:   []string{"payments"},
		},
		{
			name:     "decode with no namespace is allowed",
			method:   http.MethodPost,
			path:     "/decode",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantNS:   []string{""},
		},
		{
			name:     "unknown namespace passes through",
			method:   http.MethodPost,
			path:     "/decode",
			headers:  map[string]string{"Content-Type": "application/json", "X-Namespace": "orders.a8x72"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantNS:   []string{"orders.a8x72"},
		},
		{
			name:     "encode",
			method:   http.MethodPost,
			path:     "/encode",
			headers:  map[string]string{"Content-Type": "application/json", "X-Namespace": "payments.a8x72"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantData: []string{`encoded:"hi"`},
			wantNS:   []string{"payments"},
		},
		{
			name:     "unknown query parameters are ignored",
			method:   http.MethodPost,
			path:     "/decode?preserveStorageRefs=true",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     body(`"hi"`),
			wantCode: http.StatusOK,
			wantNS:   []string{""},
		},
		{
			name:     "download has nothing to retrieve",
			method:   http.MethodPost,
			path:     "/download",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     body(`"hi"`),
			wantCode: http.StatusBadRequest,
			wantBody: "all payloads must be storage references",
		},
		{
			name:     "wrong content type",
			method:   http.MethodPost,
			path:     "/decode",
			headers:  map[string]string{"Content-Type": "text/plain"},
			body:     body(`"hi"`),
			wantCode: http.StatusBadRequest,
			wantBody: "content-type",
		},
		{
			name:     "malformed body",
			method:   http.MethodPost,
			path:     "/decode",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     "{not json",
			wantCode: http.StatusBadRequest,
			wantBody: "failed to parse payloads",
		},
		{
			// Go's method-aware ServeMux answers a matched path used with the
			// wrong method as 405 with an Allow header, not 404. No codec-server
			// client sends anything but POST, so this divergence from sdk-go's
			// own handler (which answers 404 here) is deliberate.
			name:     "GET is not served",
			method:   http.MethodGet,
			path:     "/decode",
			wantCode: http.StatusMethodNotAllowed,
		},
		{
			name:     "unknown route",
			method:   http.MethodPost,
			path:     "/nope",
			headers:  map[string]string{"Content-Type": "application/json"},
			body:     body(`"hi"`),
			wantCode: http.StatusNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			codecs := &fakeCodecs{}
			h := codecserver.Handler(
				codecs,
				fakeResolver{"payments.a8x72": {Local: "payments", Wire: "payments.a8x72", Label: "payments.a8x72"}},
				testReporter(t),
			)

			rec := serve(t, h, tc.method, tc.path, tc.body, tc.headers)

			require.Equal(t, tc.wantCode, rec.Code, "body: %s", rec.Body.String())
			if tc.wantBody != "" {
				require.Contains(t, rec.Body.String(), tc.wantBody)
			}
			if tc.wantData != nil {
				require.Equal(t, tc.wantData, decodedData(t, rec.Body.Bytes()))
			}
			if tc.wantNS != nil {
				require.Equal(t, tc.wantNS, codecs.namespaces)
			}
		})
	}
}

// TestHandlerPassesTheLocalNameAndLabel pins that the codecs get the resolved
// identity's local name for the key policy and its label for the binding.
// Passing the local name as the label fails the translated rows; passing the
// sent name fails the "label differs from sent" row; letting the header win
// over the path fails the disagreeing row.
func TestHandlerPassesTheLocalNameAndLabel(t *testing.T) {
	t.Parallel()

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	tests := []struct {
		name      string
		path      string
		header    string
		wantLocal string
		wantLabel string
	}{
		{name: "path, translated", path: "/orders.acct/decode", wantLocal: "orders", wantLabel: "orders.acct"},
		{name: "header, translated", path: "/encode", header: "orders.acct", wantLocal: "orders", wantLabel: "orders.acct"},
		{name: "label differs from sent", path: "/decode", header: "ns1.new", wantLocal: "ns1", wantLabel: "ns1.old"},
		{name: "untranslated", path: "/decode", header: "billing", wantLocal: "billing", wantLabel: "billing"},
		{name: "path wins over header", path: "/orders.acct/decode", header: "billing", wantLocal: "orders", wantLabel: "orders.acct"},
		{name: "unnamed", path: "/decode"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			codecs := &fakeCodecs{}
			h := codecserver.Handler(codecs, fakeResolver{
				"orders.acct": {Local: "orders", Wire: "orders.acct", Label: "orders.acct"},
				"ns1.new":     {Local: "ns1", Wire: "ns1.new", Label: "ns1.old"},
			}, testReporter(t))

			headers := map[string]string{"Content-Type": "application/json"}
			if tc.header != "" {
				headers["X-Namespace"] = tc.header
			}

			rec := serve(t, h, http.MethodPost, tc.path, string(raw), headers)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, []string{tc.wantLocal}, codecs.namespaces)
			require.Equal(t, []string{tc.wantLabel}, codecs.labels)
		})
	}
}

// TestHandlerReportsAmbiguityAfterAuth pins that a name resolving to two
// identities is refused only after authentication, so an unauthenticated
// caller learns nothing about how namespaces are configured.
func TestHandlerReportsAmbiguityAfterAuth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		authErr  error
		wantCode int
		wantBody string
	}{
		{name: "rejected caller", authErr: status.Error(codes.Unauthenticated, "no"), wantCode: http.StatusUnauthorized},
		{name: "accepted caller", wantCode: http.StatusBadRequest, wantBody: "orders"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			codecs := &fakeCodecs{}
			h := codecserver.Handler(codecs, ambiguousResolver{}, testReporter(t),
				codecserver.WithAuth(&fakeAuth{err: tc.authErr}))

			rec := serve(t, h, http.MethodPost, "/decode", `{"payloads":[]}`, map[string]string{
				"Content-Type": "application/json",
				"X-Namespace":  "orders",
			})
			require.Equal(t, tc.wantCode, rec.Code, "body: %s", rec.Body.String())
			require.Contains(t, rec.Body.String(), tc.wantBody)
			require.NotContains(t, rec.Body.String(), "local name",
				"the local name can be the ambiguous one, so suggesting it misleads")
			require.Empty(t, codecs.namespaces, "an ambiguous name must never reach the codecs")
		})
	}
}

func TestHandlerPreservesPayloadCountAndOrder(t *testing.T) {
	t.Parallel()

	// The SDK's remote codec client rejects a response whose payload count does
	// not match the request's, so this is a contract, not a nicety.
	h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t))

	in := &common.Payloads{Payloads: []*common.Payload{
		{Data: []byte("first")},
		{Data: []byte("second")},
		{Data: []byte("third")},
	}}
	raw, err := protojson.Marshal(in)
	require.NoError(t, err)

	rec := serve(t, h, http.MethodPost, "/decode", string(raw),
		map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, []string{"decoded:first", "decoded:second", "decoded:third"}, decodedData(t, rec.Body.Bytes()))
}

func TestHandlerNamespaceRequiredForEncode(t *testing.T) {
	t.Parallel()

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	t.Run("encode without a namespace is rejected", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithNamespaceRequired(true))

		rec := serve(t, h, http.MethodPost, "/encode", string(raw),
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "a namespace is required")
	})

	t.Run("decode without a namespace is still allowed", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithNamespaceRequired(true))

		rec := serve(t, h, http.MethodPost, "/decode", string(raw),
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusOK, rec.Code)
	})
}

// TestHandlerNamespaceRequiredForDecode pins the strict requirement on /decode.
// Not wiring the option into the decode route fails the required rows; checking
// after the body is read fails the malformed-body row, which would answer the
// parse error instead.
func TestHandlerNamespaceRequiredForDecode(t *testing.T) {
	t.Parallel()

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	tests := []struct {
		name     string
		required bool
		body     string
		header   string
		wantCode int
	}{
		{name: "required, unnamed", required: true, body: string(raw), wantCode: http.StatusBadRequest},
		{name: "required, unnamed, empty payloads", required: true, body: `{"payloads":[]}`, wantCode: http.StatusBadRequest},
		{name: "required, unnamed, malformed body", required: true, body: "not json", wantCode: http.StatusBadRequest},
		{name: "required, named", required: true, body: string(raw), header: "orders", wantCode: http.StatusOK},
		{name: "not required, unnamed", body: string(raw), wantCode: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			codecs := &fakeCodecs{}
			h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t),
				codecserver.WithDecodeNamespaceRequired(tc.required))

			headers := map[string]string{"Content-Type": "application/json"}
			if tc.header != "" {
				headers["X-Namespace"] = tc.header
			}

			rec := serve(t, h, http.MethodPost, "/decode", tc.body, headers)
			require.Equal(t, tc.wantCode, rec.Code)
			if tc.wantCode == http.StatusBadRequest {
				require.Contains(t, rec.Body.String(), "a namespace is required")
				require.Empty(t, codecs.namespaces, "the codecs must not run")
			}
		})
	}
}

func TestHandlerAuth(t *testing.T) {
	t.Parallel()

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	t.Run("a rejected token is 401 and never reaches the codecs", func(t *testing.T) {
		t.Parallel()

		codecs := &fakeCodecs{}
		h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t),
			codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))

		rec := serve(t, h, http.MethodPost, "/decode", string(raw),
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusUnauthorized, rec.Code)
		require.Empty(t, codecs.namespaces)
	})

	t.Run("the authenticator sees the resolved local namespace", func(t *testing.T) {
		t.Parallel()

		a := &fakeAuth{}
		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{"payments.a8x72": {Local: "payments", Wire: "payments.a8x72", Label: "payments.a8x72"}}, testReporter(t),
			codecserver.WithAuth(a))

		rec := serve(t, h, http.MethodPost, "/decode", string(raw), map[string]string{
			"Content-Type": "application/json",
			"X-Namespace":  "payments.a8x72",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Len(t, a.targets, 1)
		require.Equal(t, "payments", a.targets[0].Namespace)
		require.Empty(t, a.targets[0].FullName)
		require.Equal(t, &meta.HTTPTarget{Group: meta.HTTPGroupCodecServer, Method: "POST", Path: "/decode"},
			a.targets[0].HTTP)
	})

	t.Run("the authenticator and the codec see the same path namespace", func(t *testing.T) {
		t.Parallel()

		a := &fakeAuth{}
		codecs := &fakeCodecs{}
		h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t), codecserver.WithAuth(a))

		rec := serve(t, h, http.MethodPost, "/alpha/encode", string(raw), map[string]string{
			"Content-Type": "application/json",
			"X-Namespace":  "beta",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Len(t, a.targets, 1)
		require.Equal(t, "alpha", a.targets[0].Namespace)
		require.Equal(t, []string{"alpha"}, codecs.namespaces)
	})

	t.Run("the codec sees the authorized namespace when its header is a credential", func(t *testing.T) {
		t.Parallel()

		a := &fakeAuth{secure: []string{"x-namespace"}}
		codecs := &fakeCodecs{}
		h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t),
			codecserver.WithNamespaceRequired(true),
			codecserver.WithAuth(a))

		rec := serve(t, h, http.MethodPost, "/encode", string(raw), map[string]string{
			"Content-Type": "application/json",
			"X-Namespace":  "payments",
		})
		require.Equal(t, http.StatusOK, rec.Code)
		require.Len(t, a.targets, 1)
		require.Equal(t, "payments", a.targets[0].Namespace)
		require.Equal(t, []string{"payments"}, codecs.namespaces)
	})

	t.Run("an unauthenticated request without a namespace is 401, not 400", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithNamespaceRequired(true),
			codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))

		rec := serve(t, h, http.MethodPost, "/encode", string(raw),
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("every rejection is a 4xx", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			code codes.Code
			want int
		}{
			{code: codes.PermissionDenied, want: http.StatusForbidden},
			{code: codes.Unavailable, want: http.StatusUnauthorized},
			{code: codes.DeadlineExceeded, want: http.StatusUnauthorized},
		}

		for _, tt := range tests {
			t.Run(tt.code.String(), func(t *testing.T) {
				t.Parallel()

				h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
					codecserver.WithAuth(&fakeAuth{err: status.Error(tt.code, "x")}))

				rec := serve(t, h, http.MethodPost, "/decode", string(raw),
					map[string]string{"Content-Type": "application/json"})
				require.Equal(t, tt.want, rec.Code)
			})
		}
	})

	t.Run("a rejected token is 401 on download too", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))

		rec := serve(t, h, http.MethodPost, "/download", string(raw),
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("a rejected token is 401 even with a malformed body", func(t *testing.T) {
		t.Parallel()

		// A body this handler cannot parse would 400 on its own, so this only
		// means something if auth ran first: it pins that auth runs before body
		// parsing, not just before the codec call.
		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))

		rec := serve(t, h, http.MethodPost, "/decode", "{not json",
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})
}

func TestHandlerCORS(t *testing.T) {
	t.Parallel()

	newHandler := func(t *testing.T) http.Handler {
		t.Helper()

		return codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithCORS([]string{"https://cloud.temporal.io"}, true),
			// A preflight carries no credentials, so it must be answered ahead of auth.
			codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))
	}

	t.Run("preflight is answered before auth", func(t *testing.T) {
		t.Parallel()

		rec := serve(t, newHandler(t), http.MethodOptions, "/decode", "", map[string]string{
			"Origin":                         "https://cloud.temporal.io",
			"Access-Control-Request-Method":  "POST",
			"Access-Control-Request-Headers": "authorization,authorization-extras,x-namespace",
		})

		require.Equal(t, http.StatusNoContent, rec.Code)
		require.Equal(t, "https://cloud.temporal.io", rec.Header().Get("Access-Control-Allow-Origin"))
		require.Equal(t, "true", rec.Header().Get("Access-Control-Allow-Credentials"))
		require.Contains(t, rec.Header().Get("Access-Control-Allow-Methods"), "POST")

		// The UI sends an ID token in Authorization-Extras whenever one is present;
		// omitting it here fails the preflight in the browser.
		allow := rec.Header().Get("Access-Control-Allow-Headers")
		for _, want := range []string{"Content-Type", "X-Namespace", "Authorization", "Authorization-Extras"} {
			require.Contains(t, allow, want)
		}
	})

	t.Run("a preflight never reaches the authenticator", func(t *testing.T) {
		t.Parallel()

		a := &fakeAuth{err: errors.New("bad token")}
		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithCORS([]string{"https://cloud.temporal.io"}, true),
			codecserver.WithAuth(a))

		rec := serve(t, h, http.MethodOptions, "/decode", "", map[string]string{
			"Origin":                         "https://cloud.temporal.io",
			"Access-Control-Request-Method":  "POST",
			"Access-Control-Request-Headers": "authorization,authorization-extras,x-namespace",
		})
		require.Less(t, rec.Code, 400)
		require.Empty(t, a.targets)
	})

	t.Run("a disallowed origin gets no allow-origin header but the response still varies by origin", func(t *testing.T) {
		t.Parallel()

		rec := serve(t, newHandler(t), http.MethodOptions, "/decode", "",
			map[string]string{"Origin": "https://evil.test"})
		require.Empty(t, rec.Header().Get("Access-Control-Allow-Origin"))

		// Vary: Origin is set unconditionally, not only for an allowed origin, so
		// a shared cache never replays this header-less response to a request
		// from an allowed origin. Its presence here, on a handler with CORS
		// configured, also pins that the middleware ran rather than being absent.
		require.Equal(t, "Origin", rec.Header().Get("Vary"))
	})

	t.Run("a successful POST from an allowed origin carries the allow-origin header", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithCORS([]string{"https://cloud.temporal.io"}, true))

		raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
		require.NoError(t, err)

		rec := serve(t, h, http.MethodPost, "/decode", string(raw), map[string]string{
			"Content-Type": "application/json",
			"Origin":       "https://cloud.temporal.io",
		})

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "https://cloud.temporal.io", rec.Header().Get("Access-Control-Allow-Origin"))
	})
}

func TestHandlerRejectsOversizedBody(t *testing.T) {
	t.Parallel()

	// A body of arbitrary bytes, like strings.Repeat("a", 512), is not valid
	// JSON: it 400s on the parse path regardless of the body cap, which leaves
	// the cap itself untested. Both cases here send valid protojson so a
	// passing "over the cap" case can only mean the cap did its job, and the
	// "under the cap" companion pins the boundary from the other side.
	const limit int64 = 64

	payload := func(t *testing.T, dataLen int) string {
		t.Helper()

		raw, err := protojson.Marshal(&common.Payloads{
			Payloads: []*common.Payload{{Data: []byte(strings.Repeat("a", dataLen))}},
		})
		require.NoError(t, err)

		return string(raw)
	}

	t.Run("a valid body over the cap is rejected for exceeding it", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithMaxBodyBytes(limit))

		body := payload(t, 256)
		require.Greater(t, int64(len(body)), limit, "fixture must exceed the cap for this case to mean anything")

		rec := serve(t, h, http.MethodPost, "/decode", body,
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "failed to read request body")
	})

	t.Run("a valid body under the cap is served", func(t *testing.T) {
		t.Parallel()

		h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, testReporter(t),
			codecserver.WithMaxBodyBytes(limit))

		body := payload(t, 2)
		require.LessOrEqual(t, int64(len(body)), limit, "fixture must stay under the cap for this case to mean anything")

		rec := serve(t, h, http.MethodPost, "/decode", body,
			map[string]string{"Content-Type": "application/json"})
		require.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestHandlerRequiresReporter(t *testing.T) {
	t.Parallel()

	// A nil reporter would otherwise panic inside the deferred metrics call on
	// the first request, which surfaces as a 500 and contradicts the all-4xx
	// property; failing at construction catches the wiring error instead.
	require.PanicsWithValue(t, "codecserver: Handler requires a non-nil reporter", func() {
		codecserver.Handler(&fakeCodecs{}, fakeResolver{}, nil)
	})
}

// TestHandlerHoldsDecodeBudgetThroughWrite shows /decode opens a budget before
// decoding and releases it only once the response is written, since the
// decoded payloads are held until then, and /encode, which decodes nothing,
// opens none. Releasing when Decode returns fails the decode case.
func TestHandlerHoldsDecodeBudgetThroughWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		path string
		want []string
	}{
		{path: "/decode", want: []string{"open", "decode", "write", "release"}},
		{path: "/encode", want: []string{"encode", "write"}},
	}

	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()

			codecs := &fakeCodecs{}
			h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t))
			logged := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(&eventWriter{ResponseWriter: w, codecs: codecs}, r)
			})

			raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
			require.NoError(t, err)

			rec := serve(t, logged, http.MethodPost, tc.path, string(raw),
				map[string]string{"Content-Type": "application/json"})

			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, tc.want, codecs.events)
		})
	}
}

func TestHandlerCodecFailureHidesDetail(t *testing.T) {
	t.Parallel()

	// A codec failure can carry a KMS key ARN, ciphertext metadata, or a vault
	// message; none of that may reach the response body.
	sensitive := "kms: AccessDenied unwrapping arn:aws:kms:us-east-1:111122223333:key/abcd-ef01"
	codecs := &fakeCodecs{err: errors.New(sensitive)}
	h := codecserver.Handler(codecs, fakeResolver{}, testReporter(t))

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	rec := serve(t, h, http.MethodPost, "/decode", string(raw),
		map[string]string{"Content-Type": "application/json"})

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "failed to transform payloads")
	require.NotContains(t, rec.Body.String(), "kms")
	require.NotContains(t, rec.Body.String(), "arn:aws")
}

func TestHandlerLogsCodecFailure(t *testing.T) {
	t.Parallel()

	// The detail withheld from the caller has to land somewhere, or an operator
	// sees a failing counter with nothing saying why.
	cause := errors.New("kms: AccessDenied unwrapping arn:aws:kms:us-east-1:111122223333:key/abcd-ef01")
	log := logger.NewTestLogger()
	h := codecserver.Handler(&fakeCodecs{err: cause}, fakeResolver{}, testReporter(t),
		codecserver.WithLogger(log))

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	rec := serve(t, h, http.MethodPost, "/payments/decode", string(raw),
		map[string]string{"Content-Type": "application/json"})

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.True(t, log.ContainsEntry(
		logger.LevelError,
		"Codec server failed to transform payloads",
		tag.String("route", "/decode"),
		tag.String("namespace", "payments"),
		tag.Error(cause),
	))
}

func TestHandlerReportsRejections(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	r := codecserver.NewReporter(metrics.New("test", promauto.With(reg)).ForSubsystem("codec_server"))
	h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, r,
		codecserver.WithAuth(&fakeAuth{err: errors.New("bad token")}))

	rec := serve(t, h, http.MethodPost, "/payments/decode", "{}",
		map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusUnauthorized, rec.Code)

	mfs, err := reg.Gather()
	require.NoError(t, err)

	var got []string
	for _, mf := range mfs {
		if mf.GetName() != "test_codec_server_requests_total" {
			continue
		}

		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			got = append(got, labels["route"]+" "+labels["code"])
		}
	}

	require.Equal(t, []string{"/decode 401"}, got)
}

// TestHandlerReportsRouteAsThePatternNotThePath drives a real Handler wired to
// a real Prometheus registry, rather than calling Reporter.Request directly,
// so it catches a route label carrying the request path instead of the
// matched pattern. A Namespace-prefixed path is unbounded cardinality in a
// label value, which is exactly what the route label is designed to avoid.
func TestHandlerReportsRouteAsThePatternNotThePath(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	r := codecserver.NewReporter(metrics.New("test", promauto.With(reg)).ForSubsystem("codec_server"))
	h := codecserver.Handler(&fakeCodecs{}, fakeResolver{}, r)

	raw, err := protojson.Marshal(&common.Payloads{Payloads: []*common.Payload{{Data: []byte("x")}}})
	require.NoError(t, err)

	rec := serve(t, h, http.MethodPost, "/payments.a8x72/decode", string(raw),
		map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, rec.Code)

	mfs, err := reg.Gather()
	require.NoError(t, err)

	var routeValues []string
	for _, mf := range mfs {
		if mf.GetName() != "test_codec_server_requests_total" {
			continue
		}

		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "route" {
					routeValues = append(routeValues, l.GetValue())
				}
			}
		}
	}

	require.Equal(t, []string{"/decode"}, routeValues)
}

func serve(
	t *testing.T,
	h http.Handler,
	method, path, body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewBufferString(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	return rec
}

func testReporter(t *testing.T) *codecserver.Reporter {
	t.Helper()

	return codecserver.NewReporter(
		metrics.New("test", promauto.With(prometheus.NewRegistry())).ForSubsystem("codec_server"),
	)
}

// decodedData unmarshals a protojson-encoded Payloads response, which is the
// only correct way to inspect it: its whitespace is unstable and an empty list
// marshals to "{}" rather than "{"payloads":[]}".
func decodedData(t *testing.T, raw []byte) []string {
	t.Helper()

	var out common.Payloads
	require.NoError(t, protojson.Unmarshal(raw, &out))

	data := make([]string, len(out.Payloads))
	for i, p := range out.Payloads {
		data[i] = string(p.Data)
	}

	return data
}
