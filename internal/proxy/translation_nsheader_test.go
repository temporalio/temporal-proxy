package proxy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/reflect/protoregistry"

	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/protoutil"
)

// TestTranslationSetsTheNamespaceHeader pins the outgoing temporal-namespace.
// Mapping the client's value instead of overwriting it fails the disagreeing
// rows; skipping it when the client sent none fails "identity, no header";
// requiring configured rules fails "unconfigured rules overwrite".
func TestTranslationSetsTheNamespaceHeader(t *testing.T) {
	t.Parallel()

	suffix := mustRules(t, "", ".acct", nil)
	orders := &namespace.Identity{Local: "orders", Wire: "orders.acct"}

	cases := []struct {
		name   string
		rules  namespace.Rules
		id     *namespace.Identity
		client []string
		want   []string
	}{
		{name: "identity overwrites a disagreeing header", rules: suffix, id: orders, client: []string{"billing"}, want: []string{"orders.acct"}},
		{name: "identity, no header", rules: suffix, id: orders, want: []string{"orders.acct"}},
		{name: "identity keeps an agreeing header", rules: suffix, id: orders, client: []string{"orders.acct"}, want: []string{"orders.acct"}},
		{name: "no identity maps header", rules: suffix, client: []string{"billing"}, want: []string{"billing.acct"}},
		{name: "no identity, no header", rules: suffix},
		{
			name:   "unconfigured rules overwrite",
			id:     &namespace.Identity{Local: "orders", Wire: "orders"},
			client: []string{"billing"},
			want:   []string{"orders"},
		},
		{name: "unconfigured rules leave a header alone", client: []string{"billing"}, want: []string{"billing"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			for _, v := range tc.client {
				ctx = metadata.AppendToOutgoingContext(ctx, temporalNamespaceHeader, v)
			}
			if tc.id != nil {
				ctx = namespace.With(ctx, tc.id)
			}

			var got []string
			invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				md, _ := metadata.FromOutgoingContext(ctx)
				got = md.Get(temporalNamespaceHeader)
				return nil
			}

			tr := newNSTranslation(protoutil.NewTranslator(protoregistry.GlobalFiles), tc.rules)
			req := &workflowservice.StartWorkflowExecutionRequest{}
			require.NoError(t, tr.unary(ctx, "/svc/Method", req, &workflowservice.StartWorkflowExecutionResponse{}, nil, invoker))
			require.Equal(t, tc.want, got)
		})
	}
}

func mustRules(t *testing.T, prefix, suffix string, overrides []namespace.Override) namespace.Rules {
	t.Helper()

	r, err := namespace.NewRules(prefix, suffix, overrides)
	require.NoError(t, err)

	return r
}
