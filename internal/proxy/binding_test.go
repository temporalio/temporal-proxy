package proxy_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/failure/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/notificationservice/v1"
	apiproxy "go.temporal.io/api/proxy"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/transport/meta"
	"go.temporal.io/proxy/pkg/codec"
	"go.temporal.io/proxy/pkg/crypto"
)

// TestEncryptionSealsUnderTheRemoteNamespace pins the label a sealed payload
// carries. Labeling with the local name fails the translated row; translating
// an absent namespace fails the empty row, since Remote("") is the bare suffix.
func TestEncryptionSealsUnderTheRemoteNamespace(t *testing.T) {
	t.Parallel()

	suffix := proxy.WithRemoteNamespace(func(ns string) string { return ns + ".acct" })

	tests := []struct {
		name  string
		local string
		opts  []proxy.InterceptorOption
		want  string
	}{
		{name: "translated", local: "orders", opts: []proxy.InterceptorOption{suffix}, want: "orders.acct"},
		{name: "empty namespace stays empty", local: "", opts: []proxy.InterceptorOption{suffix}, want: ""},
		{name: "untranslated", local: "orders", want: "orders"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sealed := sealThroughInterceptor(t, realVault(t, crypto.BindingPermissive), tc.local, tc.opts...)

			label, ok := sealed.GetMetadata()[codec.MetadataEncryptionNamespace]
			require.True(t, ok)
			require.Equal(t, tc.want, string(label))
		})
	}
}

// TestEncryptionComparesTheRemoteNamespace pins the comparison on the gRPC path.
// Skipping ExpectNamespace fails the strict mismatch row; not counting
// mismatches fails both mismatch rows; removing the ErrNamespaceMismatch case
// from resultLabel fails the strict mismatch row's vault_ops check.
func TestEncryptionComparesTheRemoteNamespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mode       crypto.BindingMode
		sealedIn   string
		wantErr    bool
		wantCount  bool
		wantResult string
	}{
		{name: "strict match", mode: crypto.BindingStrict, sealedIn: "orders", wantResult: "success"},
		{name: "strict mismatch", mode: crypto.BindingStrict, sealedIn: "billing", wantErr: true, wantCount: true, wantResult: "mismatch"},
		{name: "permissive mismatch", mode: crypto.BindingPermissive, sealedIn: "billing", wantCount: true, wantResult: "success"},
	}

	suffix := proxy.WithRemoteNamespace(func(ns string) string { return ns + ".acct" })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			v := realVault(t, tc.mode)
			theirs := sealThroughInterceptor(t, realVault(t, crypto.BindingPermissive), tc.sealedIn, suffix)

			reg := prometheus.NewRegistry()
			interceptor, err := proxy.CodecInterceptor(
				proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit, Vault: v, Reporter: bindingReporter(reg)},
				suffix,
			)
			require.NoError(t, err)

			resp := &workflowservice.StartWorkflowExecutionRequest{}
			err = interceptor(meta.WithNamespace(t.Context(), "orders"), "/method", startRequest(), resp, nil, respondWith(theirs))

			if tc.wantErr {
				require.ErrorContains(t, err, "different namespace")
			} else {
				require.NoError(t, err)
				require.Equal(t, `"x"`, string(resp.Input.Payloads[0].GetData()))
			}

			mismatches := gatherFamily(t, reg, "proxy_encryption_vault_namespace_mismatches_total")
			if tc.wantCount {
				require.NotNil(t, mismatches)
				require.True(t, hasLabels(mismatches, map[string]string{"namespace": "orders"}))
			} else {
				require.Nil(t, mismatches)
			}

			ops := gatherFamily(t, reg, "proxy_encryption_vault_ops_total")
			require.True(t, hasLabels(ops, map[string]string{
				"operation": "decrypt", "result": tc.wantResult, "namespace": "orders",
			}))
		})
	}
}

// TestEncryptionExemptsNexusPayloads pins that Nexus payloads crossing
// namespaces, including inside a failure nested in one, skip the comparison
// while the caller's own Nexus payloads and other payloads do not. Dropping the
// context hook fails the exempt rows; exempting whole Nexus messages fails the
// input rows.
func TestEncryptionExemptsNexusPayloads(t *testing.T) {
	t.Parallel()

	theirs := func(t *testing.T) *common.Payload {
		t.Helper()
		return sealThroughInterceptor(t, realVault(t, crypto.BindingPermissive), "billing")
	}

	callbackWith := func(t *testing.T, source *common.Payload) proto.Message {
		t.Helper()
		request := &notificationservice.OnCompleteRequest{
			Result:        &notificationservice.OnCompleteRequest_Success{Success: theirs(t)},
			SourceContext: source,
		}
		data, err := proto.Marshal(request)
		require.NoError(t, err)
		payload := &common.Payload{
			Metadata: map[string][]byte{
				"encoding":                        []byte("binary/protobuf"),
				"messageType":                     []byte(request.ProtoReflect().Descriptor().FullName()),
				apiproxy.SystemPayloadMetadataKey: []byte("true"),
			},
			Data: data,
		}
		return &workflowservice.PollNexusTaskQueueResponse{Request: &nexus.Request{
			Variant: &nexus.Request_StartOperation{StartOperation: &nexus.StartOperationRequest{Payload: payload}},
		}}
	}

	historyWith := func(attrs *history.HistoryEvent) *workflowservice.GetWorkflowExecutionHistoryResponse {
		return &workflowservice.GetWorkflowExecutionHistoryResponse{
			History: &history.History{Events: []*history.HistoryEvent{attrs}},
		}
	}

	tests := []struct {
		name    string
		reply   func(t *testing.T) proto.Message
		wantErr bool
	}{
		{
			name: "worker callback outcome can cross namespaces",
			reply: func(t *testing.T) proto.Message {
				return callbackWith(t, sealThroughInterceptor(t, realVault(t, crypto.BindingPermissive), "orders"))
			},
		},
		{
			name: "worker callback source context retains namespace binding",
			reply: func(t *testing.T) proto.Message {
				return callbackWith(t, theirs(t))
			},
			wantErr: true,
		},
		{
			name: "nexus start operation request",
			reply: func(t *testing.T) proto.Message {
				return &workflowservice.PollNexusTaskQueueResponse{Request: &nexus.Request{
					Variant: &nexus.Request_StartOperation{StartOperation: &nexus.StartOperationRequest{Payload: theirs(t)}},
				}}
			},
		},
		{
			name: "failure nested in a nexus operation failed event",
			reply: func(t *testing.T) proto.Message {
				return historyWith(&history.HistoryEvent{
					Attributes: &history.HistoryEvent_NexusOperationFailedEventAttributes{
						NexusOperationFailedEventAttributes: &history.NexusOperationFailedEventAttributes{
							Failure: &failure.Failure{
								Message: "boom",
								FailureInfo: &failure.Failure_ApplicationFailureInfo{
									ApplicationFailureInfo: &failure.ApplicationFailureInfo{
										Details: &common.Payloads{Payloads: []*common.Payload{theirs(t)}},
									},
								},
							},
						},
					},
				})
			},
		},
		{
			name: "nexus operation completed result",
			reply: func(t *testing.T) proto.Message {
				return historyWith(&history.HistoryEvent{
					Attributes: &history.HistoryEvent_NexusOperationCompletedEventAttributes{
						NexusOperationCompletedEventAttributes: &history.NexusOperationCompletedEventAttributes{
							Result: theirs(t),
						},
					},
				})
			},
		},
		{
			name: "standalone nexus operation input is not exempt",
			reply: func(t *testing.T) proto.Message {
				return &workflowservice.DescribeNexusOperationExecutionResponse{Input: theirs(t)}
			},
			wantErr: true,
		},
		{
			name: "nexus operation scheduled input is not exempt",
			reply: func(t *testing.T) proto.Message {
				return historyWith(&history.HistoryEvent{
					Attributes: &history.HistoryEvent_NexusOperationScheduledEventAttributes{
						NexusOperationScheduledEventAttributes: &history.NexusOperationScheduledEventAttributes{
							Input: theirs(t),
						},
					},
				})
			},
			wantErr: true,
		},
		{
			name: "signal from another namespace is not exempt",
			reply: func(t *testing.T) proto.Message {
				return historyWith(&history.HistoryEvent{
					Attributes: &history.HistoryEvent_WorkflowExecutionSignaledEventAttributes{
						WorkflowExecutionSignaledEventAttributes: &history.WorkflowExecutionSignaledEventAttributes{
							SignalName: "s",
							Input:      &common.Payloads{Payloads: []*common.Payload{theirs(t)}},
						},
					},
				})
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			interceptor, err := proxy.CodecInterceptor(proxy.CodecOptions{
				DecodeLimiter: testLimiter(),
				ResponseLimit: testResponseLimit,
				Vault:         realVault(t, crypto.BindingStrict),
				Reporter:      bindingReporter(prometheus.NewRegistry()),
			})
			require.NoError(t, err)

			want := tc.reply(t)
			reply := proto.Clone(want)
			proto.Reset(reply)
			invoker := func(_ context.Context, _ string, _, got any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				proto.Merge(got.(proto.Message), want)
				return nil
			}

			err = interceptor(meta.WithNamespace(t.Context(), "orders"), "/method", startRequest(), reply, nil, invoker)
			if tc.wantErr {
				require.ErrorContains(t, err, "different namespace")
				return
			}

			require.NoError(t, err)
		})
	}
}

// TestCodecsDecodeComparesTheNamedNamespace pins the codec server's decode path.
// Ignoring remote fails the strict mismatch row; comparing when remote is empty
// fails the unnamed row; enforcing outside strict fails the permissive row.
// Labeling the counter with the remote name fails the mismatch rows.
func TestCodecsDecodeComparesTheNamedNamespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		mode      crypto.BindingMode
		remote    string
		wantErr   bool
		wantCount bool
	}{
		{name: "strict match", mode: crypto.BindingStrict, remote: "billing"},
		{name: "strict mismatch", mode: crypto.BindingStrict, remote: "orders.acct", wantErr: true, wantCount: true},
		{name: "strict unnamed compares nothing", mode: crypto.BindingStrict, remote: ""},
		{name: "permissive mismatch opens and counts", mode: crypto.BindingPermissive, remote: "orders.acct", wantCount: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			codecs, err := proxy.NewCodecs(proxy.CodecOptions{
				DecodeLimiter: testLimiter(),
				ResponseLimit: testResponseLimit,
				Vault:         realVault(t, tc.mode),
				Reporter:      bindingReporter(reg),
			})
			require.NoError(t, err)

			theirs := sealThroughInterceptor(t, realVault(t, crypto.BindingPermissive), "billing")

			opened, err := codecs.Decode(t.Context(), "orders", tc.remote, []*common.Payload{theirs})
			if tc.wantErr {
				require.ErrorContains(t, err, "different namespace")
			} else {
				require.NoError(t, err)
				require.Equal(t, `"x"`, string(opened[0].GetData()))
			}

			mismatches := gatherFamily(t, reg, "proxy_encryption_vault_namespace_mismatches_total")
			if tc.wantCount {
				require.NotNil(t, mismatches)
				require.True(t, hasLabels(mismatches, map[string]string{"namespace": "orders"}))
			} else {
				require.Nil(t, mismatches)
			}
		})
	}
}

// TestCodecsEncodeLabelsWithTheRemoteName pins that the codec server's encode
// path keys by the local name and labels with the remote one. Labeling with the
// local name fails the label check; keying by the remote name fails the seal,
// since only "orders" has a key policy.
func TestCodecsEncodeLabelsWithTheRemoteName(t *testing.T) {
	t.Parallel()

	codecs, err := proxy.NewCodecs(proxy.CodecOptions{
		DecodeLimiter: testLimiter(),
		ResponseLimit: testResponseLimit,
		Vault: realVaultWith(t, crypto.BindingPermissive,
			crypto.WithKeyConfig("orders", crypto.KeyConfig{Duration: time.Hour})),
		Encrypt:  true,
		Reporter: bindingReporter(prometheus.NewRegistry()),
	})
	require.NoError(t, err)

	sealed, err := codecs.Encode(t.Context(), "orders", "orders.acct", []*common.Payload{testPayload("json/plain", `"x"`)})
	require.NoError(t, err)
	require.Equal(t, "orders.acct", string(sealed[0].GetMetadata()[codec.MetadataEncryptionNamespace]))
}

// sealThroughInterceptor seals one json payload through an encrypting
// interceptor on v for a request in local, and returns it as the upstream
// received it.
func sealThroughInterceptor(t *testing.T, v proxy.Vault, local string, opts ...proxy.InterceptorOption) *common.Payload {
	t.Helper()

	interceptor, err := proxy.CodecInterceptor(
		proxy.CodecOptions{DecodeLimiter: testLimiter(), ResponseLimit: testResponseLimit, Vault: v, Encrypt: true, Reporter: bindingReporter(prometheus.NewRegistry())},
		opts...,
	)
	require.NoError(t, err)

	var sent *common.Payload
	invoker := func(_ context.Context, _ string, req, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		sent = req.(*workflowservice.StartWorkflowExecutionRequest).Input.Payloads[0]
		return nil
	}

	ctx := meta.WithNamespace(t.Context(), local)
	require.NoError(t, interceptor(ctx, "/method", startRequest(testPayload("json/plain", `"x"`)),
		&workflowservice.StartWorkflowExecutionRequest{}, nil, invoker))
	require.Equal(t, codec.EncryptionEncoding, string(sent.GetMetadata()[codec.MetadataEncoding]))

	return sent
}

// realVault builds a vault on a fixed testing key with a default key policy, so
// vaults built separately in one test open each other's payloads.
func realVault(t *testing.T, mode crypto.BindingMode) *crypto.Vault {
	t.Helper()

	return realVaultWith(t, mode, crypto.WithDefaultKeyConfig(crypto.KeyConfig{Duration: time.Hour}))
}

// realVaultWith is realVault with opts instead of the default key policy.
func realVaultWith(t *testing.T, mode crypto.BindingMode, opts ...crypto.VaultOption) *crypto.Vault {
	t.Helper()

	uri := "testing://" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x2a}, 32))
	kek, err := crypto.NewCloudKey(t.Context(), uri)
	require.NoError(t, err)
	t.Cleanup(func() { _ = kek.Close() })

	reg, err := crypto.NewKEKRegistry(crypto.WithDefaultKey(kek))
	require.NoError(t, err)

	v, err := crypto.NewVault(reg, append(opts, crypto.WithBindingMode(mode))...)
	require.NoError(t, err)

	return v
}

// bindingReporter builds a reporter with namespace labels on, recording into reg.
func bindingReporter(reg *prometheus.Registry) *proxy.Reporter {
	return proxy.NewReporter(
		metrics.New("proxy", promauto.With(reg)).ForSubsystem("encryption"),
		proxy.WithNamespaceLabels(true),
	)
}

// TestCrossingCoversEveryNexusField pins which payload-carrying fields of the
// Nexus messages cross namespaces. A field added upstream fails the first check
// until it is classified here; a field classified here but missed by (or wrongly
// added to) crossingOf fails the second.
func TestCrossingCoversEveryNexusField(t *testing.T) {
	t.Parallel()

	crosses := map[protoreflect.FullName]bool{
		"temporal.api.common.v1.Callback.NexusHandler.source_context":                                  false,
		"temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.completion_callbacks":     false,
		"temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.completion_callbacks": false,

		"temporal.api.command.v1.ScheduleNexusOperationCommandAttributes.input":                 false,
		"temporal.api.history.v1.NexusOperationCanceledEventAttributes.failure":                 true,
		"temporal.api.history.v1.NexusOperationCancelRequestFailedEventAttributes.failure":      true,
		"temporal.api.history.v1.NexusOperationCompletedEventAttributes.result":                 true,
		"temporal.api.history.v1.NexusOperationFailedEventAttributes.failure":                   true,
		"temporal.api.history.v1.NexusOperationScheduledEventAttributes.input":                  false,
		"temporal.api.history.v1.NexusOperationTimedOutEventAttributes.failure":                 true,
		"temporal.api.nexus.v1.Endpoint.spec":                                                   false,
		"temporal.api.nexus.v1.EndpointSpec.description":                                        false,
		"temporal.api.nexus.v1.NexusOperationExecutionCancellationInfo.last_attempt_failure":    true,
		"temporal.api.nexus.v1.NexusOperationExecutionInfo.cancellation_info":                   true,
		"temporal.api.nexus.v1.NexusOperationExecutionInfo.last_attempt_failure":                true,
		"temporal.api.nexus.v1.NexusOperationExecutionInfo.search_attributes":                   false,
		"temporal.api.nexus.v1.NexusOperationExecutionInfo.user_metadata":                       false,
		"temporal.api.nexus.v1.NexusOperationExecutionListInfo.search_attributes":               false,
		"temporal.api.nexus.v1.Request.start_operation":                                         false,
		"temporal.api.nexus.v1.Response.start_operation":                                        false,
		"temporal.api.nexus.v1.StartOperationRequest.payload":                                   true,
		"temporal.api.nexus.v1.StartOperationResponse.failure":                                  false,
		"temporal.api.nexus.v1.StartOperationResponse.sync_success":                             false,
		"temporal.api.nexus.v1.StartOperationResponse.Sync.payload":                             false,
		"temporal.api.operatorservice.v1.CreateNexusEndpointRequest.spec":                       false,
		"temporal.api.operatorservice.v1.CreateNexusEndpointResponse.endpoint":                  false,
		"temporal.api.operatorservice.v1.GetNexusEndpointResponse.endpoint":                     false,
		"temporal.api.operatorservice.v1.ListNexusEndpointsResponse.endpoints":                  false,
		"temporal.api.operatorservice.v1.UpdateNexusEndpointRequest.spec":                       false,
		"temporal.api.operatorservice.v1.UpdateNexusEndpointResponse.endpoint":                  false,
		"temporal.api.workflow.v1.NexusOperationCancellationInfo.last_attempt_failure":          true,
		"temporal.api.workflow.v1.PendingNexusOperationInfo.cancellation_info":                  true,
		"temporal.api.workflow.v1.PendingNexusOperationInfo.last_attempt_failure":               true,
		"temporal.api.workflowservice.v1.CountNexusOperationExecutionsResponse.groups":          false,
		"temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.failure":       true,
		"temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.info":          false,
		"temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.input":         false,
		"temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.result":        true,
		"temporal.api.workflowservice.v1.ListNexusOperationExecutionsResponse.operations":       false,
		"temporal.api.workflowservice.v1.PollNexusOperationExecutionResponse.failure":           true,
		"temporal.api.workflowservice.v1.PollNexusOperationExecutionResponse.result":            true,
		"temporal.api.workflowservice.v1.PollNexusTaskQueueResponse.request":                    false,
		"temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest.response":             false,
		"temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest.failure":                 false,
		"temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.input":             false,
		"temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.search_attributes": false,
		"temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.user_metadata":     false,
	}

	fields := nexusPayloadFields()
	require.ElementsMatch(t, slices.Collect(maps.Keys(crosses)), slices.Collect(maps.Keys(fields)),
		"classify each new Nexus payload field here, then list it in crossingOf if it crosses namespaces")

	for name, fd := range fields {
		m := fd.mt.New()

		var v protoreflect.Value
		if fd.fd.IsList() {
			l := m.Mutable(fd.fd).List()
			v = l.NewElement()
			l.Append(v)
		} else {
			v = m.NewField(fd.fd)
			m.Set(fd.fd, v)
		}

		got := slices.Contains(proxy.CrossingOf(m.Interface()), v.Message().Interface())
		require.Equal(t, crosses[name], got, "crossingOf disagrees on %s", name)
	}
}

// nexusField is one payload-carrying field and the message type it sits on.
type nexusField struct {
	mt protoreflect.MessageType
	fd protoreflect.FieldDescriptor
}

// nexusPayloadFields returns every field of a registered Nexus message, one in
// the nexus package or named for Nexus, that can hold a payload.
func nexusPayloadFields() map[protoreflect.FullName]nexusField {
	memo := map[protoreflect.FullName]bool{}

	var reaches func(protoreflect.MessageDescriptor) bool
	reaches = func(d protoreflect.MessageDescriptor) bool {
		if v, ok := memo[d.FullName()]; ok {
			return v
		}

		memo[d.FullName()] = d.FullName() == "temporal.api.common.v1.Payload"
		for i := range d.Fields().Len() {
			if md := d.Fields().Get(i).Message(); md != nil && reaches(md) {
				memo[d.FullName()] = true
			}
		}

		return memo[d.FullName()]
	}

	fields := map[protoreflect.FullName]nexusField{}
	protoregistry.GlobalTypes.RangeMessages(func(mt protoreflect.MessageType) bool {
		d := mt.Descriptor()
		if !strings.HasPrefix(string(d.FullName()), "temporal.api.") ||
			(d.ParentFile().Package() != "temporal.api.nexus.v1" && !strings.Contains(string(d.Name()), "Nexus")) {
			return true
		}

		for i := range d.Fields().Len() {
			fd := d.Fields().Get(i)
			if md := fd.Message(); md != nil && reaches(md) {
				fields[fd.FullName()] = nexusField{mt: mt, fd: fd}
			}
		}

		return true
	})

	return fields
}
