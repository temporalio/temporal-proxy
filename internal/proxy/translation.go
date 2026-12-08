package proxy

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"go.temporal.io/proxy/internal/namespace"
	"go.temporal.io/proxy/internal/protoutil"
	"go.temporal.io/proxy/internal/rpc"
)

// temporalNamespaceHeader is the gRPC metadata key the Temporal SDK sets to the
// target namespace of a request (for routing and authorization). Upstreams that
// key off the header (for example Temporal Cloud) must see the same wire name as
// the body, so the proxy sets it rather than trusting the client's value.
const temporalNamespaceHeader = "temporal-namespace"

type (
	// nsTranslation is one upstream's namespace translation. out and in are the
	// rules' Remote and Local, taken once so a call does not build them again.
	nsTranslation struct {
		translator *protoutil.Translator
		rules      namespace.Rules
		out        func(string) string
		in         func(string) string
	}

	// translatingClientStream wraps a ClientStream to translate sent messages local
	// to remote and received messages remote to local.
	translatingClientStream struct {
		grpc.ClientStream

		translator *protoutil.Translator
		out        func(string) string
		in         func(string) string
	}
)

// TranslationDialOptions returns the dial options that install namespace
// translation on an upstream connection. Every upstream gets them: with a
// request identity the outgoing temporal-namespace is set to its wire name,
// whatever the client sent. When rules change any name, t also rewrites message
// bodies and typed error details, local to remote on the way out and remote to
// local on the way back, mapping the request's own wire name to its local name
// first.
func TranslationDialOptions(t *protoutil.Translator, rules namespace.Rules) []grpc.DialOption {
	n := newNSTranslation(t, rules)

	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(n.unary),
		grpc.WithChainStreamInterceptor(n.stream),
	}
}

// SendMsg translates the outbound message local to remote before sending.
func (s *translatingClientStream) SendMsg(m any) error {
	if pm, ok := m.(proto.Message); ok {
		s.translator.Translate(pm, s.out)
	}

	return s.ClientStream.SendMsg(m)
}

// RecvMsg translates the inbound message remote to local after receiving, and
// translates typed status details on a terminal error.
func (s *translatingClientStream) RecvMsg(m any) error {
	if err := s.ClientStream.RecvMsg(m); err != nil {
		return translateStatusError(s.translator, err, s.in)
	}

	if pm, ok := m.(proto.Message); ok {
		s.translator.Translate(pm, s.in)
	}

	return nil
}

// unary sets the namespace header, then translates the request local to remote
// before the call and the reply, or the typed details of its error, remote to
// local after it.
func (n *nsTranslation) unary(
	ctx context.Context,
	method string,
	req, reply any,
	cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	id := namespace.From(ctx)
	ctx = n.header(ctx, id)

	if !n.rules.Configured() {
		return invoker(ctx, method, req, reply, cc, opts...)
	}

	if m, ok := req.(proto.Message); ok {
		n.translator.Translate(m, n.out)
	}

	in := n.inbound(id)
	if err := invoker(ctx, method, req, reply, cc, opts...); err != nil {
		return translateStatusError(n.translator, err, in)
	}

	if m, ok := reply.(proto.Message); ok {
		n.translator.Translate(m, in)
	}

	return nil
}

// stream sets the namespace header and, when the rules change any name, wraps
// the stream so each sent message is translated local to remote and each
// received message remote to local.
func (n *nsTranslation) stream(
	ctx context.Context,
	desc *grpc.StreamDesc,
	cc *grpc.ClientConn,
	method string,
	streamer grpc.Streamer,
	opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	id := namespace.From(ctx)
	ctx = n.header(ctx, id)

	if !n.rules.Configured() {
		return streamer(ctx, desc, cc, method, opts...)
	}

	in := n.inbound(id)
	cs, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		return nil, translateStatusError(n.translator, err, in)
	}

	return &translatingClientStream{ClientStream: cs, translator: n.translator, out: n.out, in: in}, nil
}

// header returns ctx with the outgoing temporal-namespace set to id's wire name,
// replacing any value the client sent, so the upstream authorizes the namespace
// the router routed. Without an identity any client values are mapped through
// the rules instead. The metadata is copied only when it changes.
func (n *nsTranslation) header(ctx context.Context, id *namespace.Identity) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	vals := md.Get(temporalNamespaceHeader)

	if id != nil {
		if len(vals) == 1 && vals[0] == id.Wire {
			return ctx
		}

		return rpc.WithOutgoing(ctx, func(out metadata.MD) { out.Set(temporalNamespaceHeader, id.Wire) })
	}

	if len(vals) == 0 || !n.rules.Configured() {
		return ctx
	}

	return rpc.WithOutgoing(ctx, func(out metadata.MD) {
		mapped := make([]string, len(vals))
		for i, v := range vals {
			mapped[i] = n.out(v)
		}

		out.Set(temporalNamespaceHeader, mapped...)
	})
}

// inbound returns the remote to local mapping for one call. With an identity,
// the request's own wire name maps to its local name before the rules are
// consulted: an override can claim the same wire name for another local, and
// only the request knows which one it meant.
func (n *nsTranslation) inbound(id *namespace.Identity) func(string) string {
	if id == nil {
		return n.in
	}

	return func(remote string) string {
		if remote == id.Wire {
			return id.Local
		}

		return n.in(remote)
	}
}

// translateStatusError rewrites namespace names carried in the typed status
// details of a gRPC error using fn. Errors that do not carry a gRPC status, and
// the status code and free-text message, are returned unchanged; only typed
// details are translated. A nil error returns nil.
func translateStatusError(t *protoutil.Translator, err error, fn func(string) string) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	pb := st.Proto()
	if pb == nil || len(pb.Details) == 0 {
		return err
	}

	changed := false
	for i, detail := range pb.Details {
		msg, uerr := detail.UnmarshalNew()
		if uerr != nil {
			continue
		}

		original := proto.Clone(msg)
		t.Translate(msg, fn)
		if proto.Equal(original, msg) {
			// This detail carried no namespace; leave the original Any in place.
			continue
		}

		repacked, perr := anypb.New(msg)
		if perr != nil {
			continue
		}

		// Assign by index; do not struct-copy the Any (it embeds a sync.Mutex
		// via MessageState, which go vet copylocks rejects).
		pb.Details[i] = repacked
		changed = true
	}

	if !changed {
		// Nothing was translated; return the original error so its identity is
		// preserved for callers that compare by pointer.
		return err
	}

	return status.FromProto(pb).Err()
}

// newNSTranslation returns the translation for rules, rewriting bodies with t.
func newNSTranslation(t *protoutil.Translator, rules namespace.Rules) *nsTranslation {
	return &nsTranslation{translator: t, rules: rules, out: rules.Remote, in: rules.Local}
}
