//go:build integration

package e2e

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/callback/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
	"go.temporal.io/proxy/pkg/codec"
)

func TestNexusWorkerCallbackContextsAcrossNamespaces(t *testing.T) {
	server := os.Getenv("NEXUS_CONTEXT_SERVER")
	if server == "" || os.Getenv("NEXUS_CONTEXT_CALLBACKS") != "1" {
		t.Skip("start the local callback-enabled Server with run-e2e.sh")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	transports := []string{"direct", "proxy"}
	if os.Getenv("NEXUS_CONTEXT_PREVIOUS_PROXY_BIN") != "" {
		transports = append(transports, "previous-proxy-strict", "previous-proxy-transparent")
	}
	for _, transport := range transports {
		t.Run(transport, func(t *testing.T) {
			const (
				sourceQueue       = "callback-source"
				sourceService     = "callback-source-service"
				callbackQueue     = "callback-target"
				callbackService   = "callback-target-service"
				callbackOperation = "complete"
				rawOperation      = "complete-raw"
			)
			suffix := uuid.NewString()[:8]
			callerNS, handlerNS := "callback-caller-"+suffix, "callback-handler-"+suffix
			endpoint := "callback-endpoint-" + suffix
			dc := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), callbackTestCodec{})
			dial := func(address, namespace string) client.Client {
				c, err := client.DialContext(ctx, client.Options{HostPort: address, Namespace: namespace, DataConverter: dc})
				require.NoError(t, err)
				t.Cleanup(c.Close)
				return c
			}
			admin := dial(server, callerNS)
			for _, ns := range []string{callerNS, handlerNS} {
				_, err := admin.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
					Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
				})
				require.NoError(t, err)
			}
			_, err := admin.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
				Spec: &nexuspb.EndpointSpec{Name: endpoint, Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNS, TaskQueue: sourceQueue}},
				}},
			})
			require.NoError(t, err)

			address := server
			defaultKey := config.KeyPolicy{URI: testingKeyURIOf(t, 71), Duration: time.Hour}
			endpointKey := config.KeyPolicy{URI: testingKeyURIOf(t, 72), Duration: time.Hour}
			if transport == "proxy" {
				proxy := dataplanetest.Start(t, &config.Config{
					Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
					Routing:   config.Routing{DefaultUpstream: "local"},
					Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: server, Insecure: true}}},
					Encryption: config.Encryption{
						Enabled: true, Failures: true, NamespaceBinding: config.NamespaceBindingStrict, Default: &defaultKey,
						NexusEndpoints: map[string]config.KeyPolicy{endpoint: endpointKey},
					},
				})
				address = proxy.Addr()
			}
			if strings.HasPrefix(transport, "previous-proxy-") {
				address = startPreviousCallbackProxy(t, server, endpoint, defaultKey, endpointKey, transport == "previous-proxy-strict")
			}

			caller, handler := dial(address, callerNS), dial(address, handlerNS)
			source := nexus.NewService(sourceService)
			admitted, release := make(chan struct{}), make(chan struct{})
			echo := func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) { return in, nil }
			require.NoError(t, source.Register(
				nexus.NewSyncOperation("echo", echo),
				nexus.NewSyncOperation("legacy", echo),
				nexus.NewSyncOperation("rollout-delayed", func(ctx context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
					select {
					case admitted <- struct{}{}:
					case <-ctx.Done():
						return "", ctx.Err()
					}
					select {
					case <-release:
						return in, nil
					case <-ctx.Done():
						return "", ctx.Err()
					}
				}),
				nexus.NewSyncOperation("fail", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
					return "", &nexus.OperationError{State: nexus.OperationStateFailed, Cause: temporal.NewNonRetryableApplicationError("source failed", "source", nil, in)}
				}),
			))
			sourceWorker := worker.New(handler, sourceQueue, worker.Options{})
			sourceWorker.RegisterNexusService(source)
			require.NoError(t, sourceWorker.Start())
			t.Cleanup(sourceWorker.Stop)

			if transport == "previous-proxy-strict" {
				for _, envelope := range []string{"legacy", "callback-target"} {
					t.Run(envelope, func(t *testing.T) {
						mode := commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_UNSPECIFIED
						if envelope == "callback-target" {
							if os.Getenv("NEXUS_CONTEXT_CALLBACK_TARGET") == "0" {
								t.Skip("new-mode registration disabled")
							}
							mode = commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET
						}
						id := uuid.NewString()
						queue := "callback-target-strict-" + envelope
						plain := converter.GetDefaultDataConverter()
						input, err := plain.ToPayload(id)
						require.NoError(t, err)
						opaque, err := plain.ToPayload("caller data")
						require.NoError(t, err)
						started, err := caller.WorkflowService().StartNexusOperationExecution(ctx, &workflowservice.StartNexusOperationExecutionRequest{
							Namespace: callerNS, OperationId: id, RequestId: uuid.NewString(), Endpoint: endpoint, Service: sourceService, Operation: "legacy", Input: input,
							CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_NexusHandler_{NexusHandler: &commonpb.Callback_NexusHandler{
								TaskQueueName: queue, Service: callbackService, Operation: callbackOperation, SourceContext: opaque, SourceContextEncoding: mode,
							}}}},
						})
						require.NoError(t, err)
						pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
						defer cancel()
						reply, err := caller.WorkflowService().PollNexusTaskQueue(pollCtx, &workflowservice.PollNexusTaskQueueRequest{
							Namespace: callerNS, Identity: "previous-proxy-probe", TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
						})
						require.ErrorContains(t, err, "message is bound to a different namespace")
						require.Nil(t, reply)
						t.Logf("previous proxy rejected %s callback poll before task delivery: %v", envelope, err)
						described, err := admin.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
							Namespace: callerNS, OperationId: id, RunId: started.GetRunId(), IncludeOutcome: true,
						})
						require.NoError(t, err)
						require.NotNil(t, described.GetResult())
						require.Equal(t, handlerNS, string(described.GetResult().GetMetadata()[codec.MetadataEncryptionNamespace]))
						require.Len(t, described.GetCompletionCallbacks(), 1)
						require.Equal(t, mode, described.GetCompletionCallbacks()[0].GetInfo().GetCallback().GetNexusHandler().GetSourceContextEncoding())
					})
				}
				return
			}

			type observed struct {
				namespace, requestID string
				request              temporalnexus.OnCompleteRequest[string, string]
			}
			observations := make(chan observed, 16)
			var retries atomic.Int32
			target := nexus.NewService(callbackService)
			require.NoError(t, target.Register(nexus.NewSyncOperation(callbackOperation,
				func(ctx context.Context, in temporalnexus.OnCompleteRequest[string, string], options nexus.StartOperationOptions) (*temporalnexus.OnCompleteResponse, error) {
					observations <- observed{namespace: temporalnexus.GetOperationInfo(ctx).Namespace, requestID: options.RequestID, request: in}
					if in.SourceContext != nil && *in.SourceContext == "retry" && retries.Add(1) == 1 {
						return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "retry the callback")
					}
					return &temporalnexus.OnCompleteResponse{}, nil
				},
			)))
			rawObservations := make(chan temporalnexus.OnCompleteRequest[converter.RawValue, converter.RawValue], 1)
			require.NoError(t, target.Register(nexus.NewSyncOperation(rawOperation,
				func(_ context.Context, in temporalnexus.OnCompleteRequest[converter.RawValue, converter.RawValue], _ nexus.StartOperationOptions) (temporalnexus.OnCompleteResponse, error) {
					rawObservations <- in
					return temporalnexus.OnCompleteResponse{}, nil
				},
			)))
			targetWorker := worker.New(caller, callbackQueue, worker.Options{})
			targetWorker.RegisterNexusService(target)
			require.NoError(t, targetWorker.Start())
			stopTarget := sync.OnceFunc(targetWorker.Stop)
			t.Cleanup(stopTarget)
			next := func(t *testing.T) observed {
				t.Helper()
				select {
				case o := <-observations:
					require.Equal(t, callerNS, o.namespace)
					return o
				case <-ctx.Done():
					t.Fatal(ctx.Err())
					return observed{}
				}
			}

			callbackState := func(t *testing.T, id, runID string, state enumspb.CallbackState) (*callback.CallbackInfo, *workflowservice.DescribeNexusOperationExecutionResponse) {
				t.Helper()
				var info *callback.CallbackInfo
				var described *workflowservice.DescribeNexusOperationExecutionResponse
				require.EventuallyWithT(t, func(check *assert.CollectT) {
					var err error
					described, err = admin.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
						Namespace: callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
					})
					require.NoError(check, err)
					require.Len(check, described.GetCompletionCallbacks(), 1)
					info = described.GetCompletionCallbacks()[0].GetInfo()
					require.Equal(check, state, info.GetState(), "%v", info.GetLastAttemptFailure())
				}, 10*time.Second, 50*time.Millisecond)
				return info, described
			}
			completed := func(t *testing.T, id, runID string) (*callback.CallbackInfo, *workflowservice.DescribeNexusOperationExecutionResponse) {
				t.Helper()
				return callbackState(t, id, runID, enumspb.CALLBACK_STATE_SUCCEEDED)
			}
			assertSealed := func(t *testing.T, p *commonpb.Payload, namespace string, key config.KeyPolicy) {
				t.Helper()
				require.Equal(t, codec.EncryptionEncoding, string(p.GetMetadata()[codec.MetadataEncoding]))
				require.Equal(t, namespace, string(p.GetMetadata()[codec.MetadataEncryptionNamespace]))
				require.Equal(t, "base64key://"+key.URI.Host, string(p.GetMetadata()[codec.MetadataEncryptionKeyID]))
			}

			nc, err := caller.NewNexusClient(client.NexusClientOptions{Endpoint: endpoint, Service: sourceService})
			require.NoError(t, err)
			targetEnabled := os.Getenv("NEXUS_CONTEXT_CALLBACK_TARGET") != "0"
			previousServer := os.Getenv("NEXUS_CONTEXT_EXPECT_PREVIOUS_SERVER") == "1"
			if !targetEnabled && os.Getenv("NEXUS_CONTEXT_EXPECT_GATE") == "1" {
				_, err := nc.ExecuteOperation(ctx, "echo", "must be rejected", client.StartNexusOperationOptions{
					ID: uuid.NewString(), CompletionCallbacks: []client.NexusCompletionCallback{{
						TaskQueue: callbackQueue, Service: callbackService, Operation: callbackOperation, SourceContext: "gate",
					}},
				})
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
			}
			if targetEnabled {
				for _, tc := range []struct {
					name, operation string
					source          any
				}{
					{"success", "echo", "opaque data"},
					{"failure", "fail", "opaque data"},
					{"optional-source-absent", "echo", nil},
					{"retry", "echo", "retry"},
				} {
					t.Run(tc.name, func(t *testing.T) {
						id := uuid.NewString()
						handle, err := nc.ExecuteOperation(ctx, tc.operation, id, client.StartNexusOperationOptions{
							ID: id, CompletionCallbacks: []client.NexusCompletionCallback{{
								TaskQueue: callbackQueue, Service: callbackService, Operation: callbackOperation, SourceContext: tc.source,
							}},
						})
						require.NoError(t, err)
						got := next(t)
						require.EqualValues(t, commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET, got.request.SourceContextEncoding)
						require.NotNil(t, got.request.Source)
						require.Equal(t, temporalnexus.CompletionSourceKindNexus{Value: temporalnexus.NexusCompletionSource{
							Endpoint: endpoint, Service: sourceService, Operation: tc.operation,
						}}, got.request.Source.Kind)
						if tc.source == nil {
							require.Nil(t, got.request.SourceContext)
						} else {
							require.NotNil(t, got.request.SourceContext)
							require.Equal(t, tc.source, *got.request.SourceContext)
						}
						if tc.operation == "fail" {
							failed, ok := got.request.Result.(temporalnexus.OnCompleteRequestResultFailure[string])
							require.True(t, ok)
							var details string
							for e := failed.Value; e != nil; e = errors.Unwrap(e) {
								if app, ok := e.(*temporal.ApplicationError); ok && app.HasDetails() {
									require.NoError(t, app.Details(&details))
									break
								}
							}
							require.Equal(t, id, details)
						} else {
							require.Equal(t, temporalnexus.OnCompleteRequestResultSuccess[string]{Value: id}, got.request.Result)
						}
						if tc.name == "retry" {
							retried := next(t)
							require.Equal(t, got.requestID, retried.requestID)
							require.Equal(t, got.request, retried.request)
						}
						info, described := completed(t, id, handle.GetRunID())
						stored := info.GetCallback().GetNexusHandler()
						require.Equal(t, commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET, stored.GetSourceContextEncoding())
						if transport == "proxy" && tc.source != nil {
							assertSealed(t, stored.GetSourceContext(), callerNS, defaultKey)
						}
						if transport == "proxy" && tc.operation == "echo" {
							assertSealed(t, described.GetResult(), handlerNS, endpointKey)
						}
					})
				}
				t.Run("raw-values", func(t *testing.T) {
					id := uuid.NewString()
					handle, err := nc.ExecuteOperation(ctx, "echo", id, client.StartNexusOperationOptions{
						ID: id, CompletionCallbacks: []client.NexusCompletionCallback{{
							TaskQueue: callbackQueue, Service: callbackService, Operation: rawOperation, SourceContext: "raw opaque data",
						}},
					})
					require.NoError(t, err)
					var received temporalnexus.OnCompleteRequest[converter.RawValue, converter.RawValue]
					select {
					case received = <-rawObservations:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					success, ok := received.Result.(temporalnexus.OnCompleteRequestResultSuccess[converter.RawValue])
					require.True(t, ok)
					require.NotNil(t, received.SourceContext)
					plain := converter.GetDefaultDataConverter()
					var decodedSource, decodedResult string
					require.NoError(t, plain.FromPayload(received.SourceContext.Payload(), &decodedSource))
					require.NoError(t, plain.FromPayload(success.Value.Payload(), &decodedResult))
					require.Equal(t, "raw opaque data", decodedSource)
					require.Equal(t, id, decodedResult)
					completed(t, id, handle.GetRunID())
				})
			}

			startLegacy := func(t *testing.T, queue string) (id, runID string) {
				t.Helper()
				plain := converter.GetDefaultDataConverter()
				id = uuid.NewString()
				input, err := plain.ToPayload(id)
				require.NoError(t, err)
				contextPayload, err := plain.ToPayload("legacy opaque data")
				require.NoError(t, err)
				started, err := caller.WorkflowService().StartNexusOperationExecution(ctx, &workflowservice.StartNexusOperationExecutionRequest{
					Namespace: callerNS, OperationId: id, RequestId: uuid.NewString(), Endpoint: endpoint, Service: sourceService, Operation: "legacy", Input: input,
					CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_NexusHandler_{NexusHandler: &commonpb.Callback_NexusHandler{
						TaskQueueName: queue, Service: callbackService, Operation: callbackOperation, SourceContext: contextPayload,
					}}}},
				})
				require.NoError(t, err)
				return id, started.GetRunId()
			}
			t.Run("legacy-envelope", func(t *testing.T) {
				id, runID := startLegacy(t, callbackQueue)
				got := next(t).request
				require.Zero(t, got.SourceContextEncoding)
				require.Nil(t, got.Source)
				require.NotNil(t, got.SourceContext)
				require.Equal(t, "legacy opaque data", *got.SourceContext)
				require.Equal(t, temporalnexus.OnCompleteRequestResultSuccess[string]{Value: id}, got.Result)
				info, _ := completed(t, id, runID)
				require.Zero(t, info.GetCallback().GetNexusHandler().GetSourceContextEncoding())
			})
			if bin := os.Getenv("NEXUS_CONTEXT_PREVIOUS_WORKER_BIN"); bin != "" {
				startOldWorker := func(t *testing.T, queue string) func() string {
					t.Helper()
					return startCallbackProcess(t, bin, []string{
						"NEXUS_CONTEXT_PREVIOUS_WORKER_ADDR=" + address,
						"NEXUS_CONTEXT_PREVIOUS_WORKER_NAMESPACE=" + callerNS,
						"NEXUS_CONTEXT_PREVIOUS_WORKER_QUEUE=" + queue,
						"NEXUS_CONTEXT_PREVIOUS_WORKER_SERVICE=" + callbackService,
						"NEXUS_CONTEXT_PREVIOUS_WORKER_OPERATION=" + callbackOperation,
					})
				}
				t.Run("previous-worker", func(t *testing.T) {
					const queue = "callback-target-previous"
					readOutput := startOldWorker(t, queue)
					id, runID := startLegacy(t, queue)
					completed(t, id, runID)
					require.Contains(t, readOutput(), "descriptor=false mode=false sourceDecoded=true resultDecoded=true")
					if !targetEnabled && !previousServer {
						return
					}
					id = uuid.NewString()
					handle, err := nc.ExecuteOperation(ctx, "echo", id, client.StartNexusOperationOptions{
						ID: id, CompletionCallbacks: []client.NexusCompletionCallback{{
							TaskQueue: queue, Service: callbackService, Operation: callbackOperation, SourceContext: "target encoded",
						}},
					})
					require.NoError(t, err)
					var result string
					require.NoError(t, handle.Get(ctx, &result))
					require.Equal(t, id, result)
					info, _ := callbackState(t, id, handle.GetRunID(), enumspb.CALLBACK_STATE_FAILED)
					require.EqualValues(t, 1, info.GetAttempt())
					if previousServer {
						require.Contains(t, readOutput(), "descriptor=false mode=false sourceDecoded=false resultDecoded=false")
						t.Log("previous Server accepted the registration and delivered a legacy envelope for the protected payloads")
					} else {
						require.Contains(t, readOutput(), "descriptor=true mode=true sourceDecoded=false resultDecoded=false")
						t.Log("previous worker received both new fields and could decode neither protected payload")
					}
					require.Equal(t, 2, strings.Count(readOutput(), "callback probe:"))
				})
				if os.Getenv("NEXUS_CONTEXT_TEST_ROLLBACK") == "1" && transport == "proxy" {
					t.Run("rollback-drain", func(t *testing.T) {
						require.True(t, targetEnabled)
						id := uuid.NewString()
						options := client.StartNexusOperationOptions{ID: id, CompletionCallbacks: []client.NexusCompletionCallback{{
							TaskQueue: callbackQueue, Service: callbackService, Operation: callbackOperation, SourceContext: "registered before rollback",
						}}}
						handle, err := nc.ExecuteOperation(ctx, "rollout-delayed", id, options)
						require.NoError(t, err)
						select {
						case <-admitted:
						case <-time.After(5 * time.Second):
							t.Fatal("operation did not reach source worker")
						}

						disableCallbackTargetEncoding(t, callerNS)
						// The missing queue makes the probe invalid even before the gate closes.
						require.EventuallyWithT(t, func(check *assert.CollectT) {
							_, err := caller.WorkflowService().StartNexusOperationExecution(ctx, &workflowservice.StartNexusOperationExecutionRequest{
								Namespace: callerNS, OperationId: uuid.NewString(), RequestId: uuid.NewString(), Endpoint: endpoint, Service: sourceService, Operation: "echo",
								CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_NexusHandler_{NexusHandler: &commonpb.Callback_NexusHandler{
									Service: callbackService, Operation: callbackOperation,
									SourceContextEncoding: commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET,
								}}}},
							})
							require.ErrorAs(check, err, new(*serviceerror.FailedPrecondition))
						}, 12*time.Second, 100*time.Millisecond)
						options.ID = uuid.NewString()
						_, err = nc.ExecuteOperation(ctx, "echo", "blocked after rollback", options)
						require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
						t.Log("new-mode registration rejected after the caller Namespace gate closed")

						close(release)
						got := next(t).request
						require.EqualValues(t, commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET, got.SourceContextEncoding)
						require.NotNil(t, got.SourceContext)
						require.Equal(t, "registered before rollback", *got.SourceContext)
						require.Equal(t, temporalnexus.OnCompleteRequestResultSuccess[string]{Value: id}, got.Result)
						completed(t, id, handle.GetRunID())
						t.Log("previously registered callback completed after the gate closed")

						stopTarget()
						readOutput := startOldWorker(t, callbackQueue)
						legacyID, runID := startLegacy(t, callbackQueue)
						completed(t, legacyID, runID)
						require.Contains(t, readOutput(), "descriptor=false mode=false sourceDecoded=true resultDecoded=true")
						t.Log("previous worker completed a legacy callback on the same queue after the drain")
					})
				}
			}
		})
	}
}

func disableCallbackTargetEncoding(t *testing.T, namespace string) {
	t.Helper()
	path := os.Getenv("NEXUS_CONTEXT_DYNAMIC_CONFIG")
	require.NotEmpty(t, path)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	const setting = "nexusoperation.enableCallbackTargetEncoding:\n"
	require.Contains(t, string(before), setting)
	override := fmt.Sprintf("%s  - value: false\n    constraints:\n      namespace: %q\n", setting, namespace)
	after := strings.Replace(string(before), setting, override, 1)
	require.NoError(t, os.WriteFile(path+".next", []byte(after), 0600))
	require.NoError(t, os.Rename(path+".next", path))
}

// This test codec authenticates the full selected context. It uses public test
// keys so it can catch a wrong field selector independently of proxy encryption.
type callbackTestCodec struct{ key string }

const callbackTestEncoding = "binary/callback-context-test"

func (callbackTestCodec) WithSerializationContext(sc converter.SerializationContext) converter.PayloadCodec {
	switch sc := sc.(type) {
	case converter.NexusCallbackSerializationContext:
		return callbackTestCodec{key: fmt.Sprintf("callback:%q/%q/%q", sc.Namespace, sc.Service, sc.Operation)}
	case converter.NexusSerializationContext:
		if sc.Endpoint != "" && sc.Operation != "legacy" {
			return callbackTestCodec{key: fmt.Sprintf("source:%q/%q/%q", sc.Endpoint, sc.Service, sc.Operation)}
		}
	}
	return callbackTestCodec{}
}

func (c callbackTestCodec) aead() (cipher.AEAD, error) {
	key := sha256.Sum256([]byte(c.key))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (c callbackTestCodec) Encode(in []*commonpb.Payload) ([]*commonpb.Payload, error) {
	if c.key == "" {
		return in, nil
	}
	aead, err := c.aead()
	if err != nil {
		return nil, err
	}
	out := make([]*commonpb.Payload, len(in))
	for i, p := range in {
		data, err := proto.Marshal(p)
		if err != nil {
			return nil, err
		}
		out[i] = &commonpb.Payload{
			Metadata: map[string][]byte{converter.MetadataEncoding: []byte(callbackTestEncoding)},
			Data:     aead.Seal(nil, nil, data, nil),
		}
	}
	return out, nil
}

func (c callbackTestCodec) Decode(in []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := append([]*commonpb.Payload(nil), in...)
	for i, p := range in {
		if string(p.GetMetadata()[converter.MetadataEncoding]) != callbackTestEncoding {
			continue
		}
		aead, err := c.aead()
		if err != nil {
			return nil, err
		}
		data, err := aead.Open(nil, nil, p.GetData(), nil)
		if err != nil {
			return nil, fmt.Errorf("callback test payload used the wrong context: %w", err)
		}
		out[i] = new(commonpb.Payload)
		if err := proto.Unmarshal(data, out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}
