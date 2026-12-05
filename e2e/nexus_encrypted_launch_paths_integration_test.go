//go:build integration

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
	"go.temporal.io/proxy/pkg/codec"
	"go.temporal.io/proxy/pkg/crypto"
)

const protectedService = "launch-paths"

func TestNexusEncryptedLaunchPaths(t *testing.T) {
	server := os.Getenv("NEXUS_CONTEXT_SERVER")
	if server == "" {
		t.Skip("start local Temporal Server with run-e2e.sh")
	}
	if os.Getenv("WORKFLOW_CACHE_SIZE") == "0" {
		worker.SetStickyWorkflowCacheSize(0)
	}
	suffix := uuid.NewString()[:8]
	callerNS, handlerNS := "launch-caller-"+suffix, "launch-handler-"+suffix
	direct, err := client.DialContext(t.Context(), client.Options{HostPort: server, Namespace: callerNS})
	require.NoError(t, err)
	t.Cleanup(direct.Close)
	for _, namespace := range []string{callerNS, handlerNS} {
		_, err := direct.WorkflowService().RegisterNamespace(t.Context(), &workflowservice.RegisterNamespaceRequest{
			Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		require.NoError(t, err)
	}
	for _, endpoint := range []struct {
		name string
		seed byte
	}{{"blue", 106}, {"green", 107}} {
		t.Run(endpoint.name, func(t *testing.T) {
			for _, scenario := range []struct {
				name string
				run  func(*testing.T, protectedNexusRoute)
			}{
				{"workflow-cancel", testProtectedWorkflowCancellation},
				{"direct-sdk", testDirectEnvelopeHandler},
				{"direct-sdk-workflow", testDirectWorkflowEnvelopeHandler},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					name := "launch-" + endpoint.name + "-" + scenario.name + "-" + suffix
					_, err := direct.OperatorService().CreateNexusEndpoint(t.Context(), &operatorservice.CreateNexusEndpointRequest{
						Spec: &nexuspb.EndpointSpec{Name: name, Target: &nexuspb.EndpointTarget{
							Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNS, TaskQueue: name}},
						}},
					})
					require.NoError(t, err)
					fixture := protectedNexusRoute{
						server: server, callerNS: callerNS, handlerNS: handlerNS, endpoint: name, admin: direct.WorkflowService(),
						callerKey:   config.KeyPolicy{URI: testingKeyURIOf(t, 104), Duration: time.Hour},
						handlerKey:  config.KeyPolicy{URI: testingKeyURIOf(t, 105), Duration: time.Hour},
						endpointKey: config.KeyPolicy{URI: testingKeyURIOf(t, endpoint.seed), Duration: time.Hour},
					}
					scenario.run(t, fixture)
				})
			}
		})
	}
}

type protectedNexusRoute struct {
	server, callerNS, handlerNS, endpoint string
	callerKey, handlerKey, endpointKey    config.KeyPolicy
	admin                                 workflowservice.WorkflowServiceClient
}

func (r protectedNexusRoute) proxyConfig(defaultKey config.KeyPolicy) *config.Config {
	return &config.Config{
		Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
		Routing:   config.Routing{DefaultUpstream: "local"},
		Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: r.server, Insecure: true}}},
		Encryption: config.Encryption{
			Enabled: true, Failures: true, NamespaceBinding: config.NamespaceBindingStrict,
			Default: &defaultKey, NexusEndpoints: map[string]config.KeyPolicy{r.endpoint: r.endpointKey},
		},
	}
}

type protectedHTTPCall func(t *testing.T, method, path string, body any, status int) []byte

func (r protectedNexusRoute) mount(t *testing.T) protectedHTTPCall {
	t.Helper()
	const token = "launch-path-local-test"
	cfg := r.proxyConfig(r.callerKey)
	cfg.HTTP.StandaloneNexus = config.StandaloneNexus{
		Listen: config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
		Connectors: []config.NexusConnector{{Name: "caller", Namespace: r.callerNS, PathPrefix: "/caller",
			Auth: &config.AuthConfig{StaticToken: &config.StaticTokenConfig{Token: token}}}},
	}
	proxy := dataplanetest.Start(t, cfg)
	httpClient := &http.Client{Timeout: 25 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	return func(t *testing.T, method, path string, body any, status int) []byte {
		t.Helper()
		var data []byte
		if body != nil {
			var err error
			data, err = json.Marshal(body)
			require.NoError(t, err)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+proxy.NexusHTTPAddr()+"/caller"+path, bytes.NewReader(data))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		response, err := httpClient.Do(req)
		require.NoError(t, err)
		defer response.Body.Close()
		data, err = io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s %s: %s", method, path, data)
		return data
	}
}

func (r protectedNexusRoute) start(t *testing.T, call protectedHTTPCall, id, operation string) string {
	t.Helper()
	data := call(t, http.MethodPost, "/operations/"+id, map[string]string{
		"endpoint": r.endpoint, "service": protectedService, "operation": operation, "input": id, "scheduleToCloseTimeout": "45s",
	}, http.StatusCreated)
	started := new(workflowservice.StartNexusOperationExecutionResponse)
	require.NoError(t, protojson.Unmarshal(data, started))
	require.NotEmpty(t, started.GetRunId())
	return started.GetRunId()
}

func (r protectedNexusRoute) rawOperation(t *testing.T, id, runID string) *workflowservice.DescribeNexusOperationExecutionResponse {
	t.Helper()
	result, err := r.admin.DescribeNexusOperationExecution(t.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
		Namespace: r.callerNS, OperationId: id, RunId: runID, IncludeInput: true, IncludeOutcome: true,
	})
	require.NoError(t, err)
	requireSealedBy(t, result.GetInput(), r.callerNS, r.endpointKey)
	return result
}

func testProtectedWorkflowCancellation(t *testing.T, route protectedNexusRoute) {
	call := route.mount(t)
	handlerProxy := dataplanetest.Start(t, route.proxyConfig(route.handlerKey))
	handler, err := client.DialContext(t.Context(), client.Options{
		HostPort: handlerProxy.Addr(), Namespace: route.handlerNS,
		DataConverter: converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), cancellationContextProbe("")),
	})
	require.NoError(t, err)
	t.Cleanup(handler.Close)
	service := nexus.NewService(protectedService)
	require.NoError(t, service.Register(temporalnexus.NewWorkflowRunOperation("cancel-workflow", cancelWithDetailsWorkflow,
		func(_ context.Context, id string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: id}, nil
		})))
	receiver := worker.New(handler, route.endpoint, worker.Options{})
	receiver.RegisterNexusService(service)
	receiver.RegisterWorkflow(cancelWithDetailsWorkflow)
	require.NoError(t, receiver.Start())
	t.Cleanup(receiver.Stop)

	id := uuid.NewString()
	runID := route.start(t, call, id, "cancel-workflow")
	path, query := "/operations/"+id, "?noPayloadShorthand&runId="+runID
	pending := new(workflowservice.PollNexusOperationExecutionResponse)
	require.NoError(t, protojson.Unmarshal(call(t, http.MethodGet, path+"/poll"+query+"&waitStage=NEXUS_OPERATION_WAIT_STAGE_STARTED", nil, http.StatusOK), pending))
	require.NotEmpty(t, pending.GetOperationToken())
	require.Nil(t, pending.GetOutcome())
	call(t, http.MethodPost, path+"/cancel"+query, nil, http.StatusAccepted)

	pollFailure := call(t, http.MethodGet, path+"/poll"+query+"&waitStage=NEXUS_OPERATION_WAIT_STAGE_CLOSED", nil, http.StatusFailedDependency)
	assertHTTPNexusFailureDetail(t, pollFailure, id)
	described := new(workflowservice.DescribeNexusOperationExecutionResponse)
	require.NoError(t, protojson.Unmarshal(call(t, http.MethodGet, path+query+"&includeOutcome=true", nil, http.StatusOK), described))
	require.Equal(t, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED, described.GetInfo().GetStatus())
	requirePlainNexusDetail(t, described.GetFailure(), id)
	decoded := getLaunchFailureDetails(described.GetFailure()).GetPayloads()
	require.Len(t, decoded, 1)
	require.Equal(t, route.endpoint, string(decoded[0].GetMetadata()[cancellationProbeMetadata]), "Go SDK must select the Nexus context before encoding details")

	stored := route.rawOperation(t, id, runID)
	details := getLaunchFailureDetails(stored.GetFailure())
	require.Len(t, details.GetPayloads(), 1)
	requireSealedBy(t, details.GetPayloads()[0], route.handlerNS, route.endpointKey)
	workflowDetails := route.workflowCanceledDetails(t, id)
	require.True(t, proto.Equal(details, workflowDetails), "Server must carry the sealed details unchanged into the SANO cancellation")

	// An ordinary Workflow on the same worker keeps the Namespace key.
	ordinaryID := uuid.NewString()
	ordinary, err := handler.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: ordinaryID, TaskQueue: route.endpoint}, cancelWithDetailsWorkflow, ordinaryID)
	require.NoError(t, err)
	require.NoError(t, handler.CancelWorkflow(t.Context(), ordinaryID, ordinary.GetRunID()))
	var canceled *temporal.CanceledError
	require.ErrorAs(t, ordinary.Get(t.Context(), nil), &canceled)
	var ordinaryDetail string
	require.NoError(t, canceled.Details(&ordinaryDetail))
	require.Equal(t, ordinaryID, ordinaryDetail)
	ordinaryDetails := route.workflowCanceledDetails(t, ordinaryID)
	require.Len(t, ordinaryDetails.GetPayloads(), 1)
	requireSealedBy(t, ordinaryDetails.GetPayloads()[0], route.handlerNS, route.handlerKey)
	t.Log("HTTP cancel returned decoded Workflow cancellation details; protected and ordinary close events used their respective keys")
}

func cancelWithDetailsWorkflow(ctx workflow.Context, value string) (string, error) {
	ctx.Done().Receive(ctx, nil)
	return "", temporal.NewCanceledError(value)
}

const cancellationProbeMetadata = "test-nexus-serialization-endpoint"

type cancellationContextProbe string

func (cancellationContextProbe) WithSerializationContext(ctx converter.SerializationContext) converter.PayloadCodec {
	nexusContext, _ := ctx.(converter.NexusSerializationContext)
	return cancellationContextProbe(nexusContext.Endpoint)
}

func (endpoint cancellationContextProbe) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	if endpoint == "" {
		return payloads, nil
	}
	marked := make([]*commonpb.Payload, len(payloads))
	for i, payload := range payloads {
		marked[i] = proto.CloneOf(payload)
		marked[i].Metadata[cancellationProbeMetadata] = []byte(endpoint)
	}
	return marked, nil
}

func (cancellationContextProbe) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	return payloads, nil
}

func (r protectedNexusRoute) workflowCanceledDetails(t *testing.T, id string) *commonpb.Payloads {
	t.Helper()
	history, err := r.admin.GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: r.handlerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: id},
		HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
	})
	require.NoError(t, err)
	events := history.GetHistory().GetEvents()
	require.Len(t, events, 1)
	require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, events[0].GetEventType())
	return events[0].GetWorkflowExecutionCanceledEventAttributes().GetDetails()
}

func getLaunchFailureDetails(failure *failurepb.Failure) *commonpb.Payloads {
	for ; failure != nil; failure = failure.GetCause() {
		if details := failure.GetCanceledFailureInfo().GetDetails(); details != nil {
			return details
		}
		if details := failure.GetApplicationFailureInfo().GetDetails(); details != nil {
			return details
		}
	}
	return nil
}

func assertHTTPNexusFailureDetail(t *testing.T, body []byte, expected string) {
	t.Helper()
	var wire nexus.Failure
	require.NoError(t, json.Unmarshal(body, &wire))
	for cause := &wire; cause != nil; cause = cause.Cause {
		if cause.Metadata["type"] != "temporal.api.failure.v1.Failure" {
			continue
		}
		var failure failurepb.Failure
		require.NoError(t, protojson.Unmarshal(cause.Details, &failure))
		if getLaunchFailureDetails(&failure) != nil {
			requirePlainNexusDetail(t, &failure, expected)
			return
		}
	}
	t.Fatalf("HTTP Poll failure had no Temporal details: %s", body)
}

func requirePlainNexusDetail(t *testing.T, failure *failurepb.Failure, expected string) {
	t.Helper()
	var value string
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(getLaunchFailureDetails(failure), &value))
	require.Equal(t, expected, value)
}

func requireSealedBy(t *testing.T, payload *commonpb.Payload, namespace string, key config.KeyPolicy) {
	t.Helper()
	md := payload.GetMetadata()
	require.Equal(t, codec.EncryptionEncoding, string(md[codec.MetadataEncoding]))
	require.Equal(t, "base64key://"+key.URI.Host, string(md[codec.MetadataEncryptionKeyID]))
	require.Equal(t, namespace, string(md[codec.MetadataEncryptionNamespace]))
	require.NotEmpty(t, md[codec.MetadataEncryptionDEK])
}

func testDirectEnvelopeHandler(t *testing.T, route protectedNexusRoute) {
	call := route.mount(t)
	handler := route.dialDirectHandler(t, false)
	service := nexus.NewService(protectedService)
	require.NoError(t, service.Register(
		nexus.NewSyncOperation("direct-success", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
			return "handler opened " + in, nil
		}),
		nexus.NewSyncOperation("direct-failure", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
			return "", &nexus.OperationError{State: nexus.OperationStateFailed, Cause: temporal.NewNonRetryableApplicationError("direct operation failure", "direct", nil, in)}
		}),
		nexus.NewSyncOperation("direct-handler-failure", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
			return "", &nexus.HandlerError{Type: nexus.HandlerErrorTypeBadRequest, Cause: temporal.NewNonRetryableApplicationError("direct handler failure", "direct", nil, in)}
		}),
	))
	receiver := worker.New(handler, route.endpoint, worker.Options{})
	receiver.RegisterNexusService(service)
	require.NoError(t, receiver.Start())
	t.Cleanup(receiver.Stop)
	for _, operation := range []string{"direct-success", "direct-failure", "direct-handler-failure"} {
		t.Run(operation, func(t *testing.T) {
			id := uuid.NewString()
			runID := route.start(t, call, id, operation)
			path, query := "/operations/"+id, "?noPayloadShorthand&runId="+runID
			pollPath := path + "/poll" + query + "&waitStage=NEXUS_OPERATION_WAIT_STAGE_CLOSED"
			describe := func() *workflowservice.DescribeNexusOperationExecutionResponse {
				described := new(workflowservice.DescribeNexusOperationExecutionResponse)
				data := call(t, http.MethodGet, path+query+"&includeOutcome=true", nil, http.StatusOK)
				require.NoError(t, protojson.Unmarshal(data, described))
				return described
			}
			if operation == "direct-success" {
				polled := new(workflowservice.PollNexusOperationExecutionResponse)
				require.NoError(t, protojson.Unmarshal(call(t, http.MethodGet, pollPath, nil, http.StatusOK), polled))
				require.Equal(t, route.endpoint, polled.GetPropagatedNexusSerializationContext().GetEndpoint())
				var value string
				require.NoError(t, converter.GetDefaultDataConverter().FromPayload(polled.GetResult(), &value))
				require.Equal(t, "handler opened "+id, value)
				require.True(t, proto.Equal(polled.GetResult(), describe().GetResult()))
				requireSealedBy(t, route.rawOperation(t, id, runID).GetResult(), route.handlerNS, route.endpointKey)
				return
			}
			data := call(t, http.MethodGet, pollPath, nil, http.StatusFailedDependency)
			assertHTTPNexusFailureDetail(t, data, id)
			requirePlainNexusDetail(t, describe().GetFailure(), id)
			require.NotContains(t, string(data), codec.EncodedFailureMessage)
			stored := route.rawOperation(t, id, runID).GetFailure()
			details := getLaunchFailureDetails(stored)
			require.Len(t, details.GetPayloads(), 1)
			requireSealedBy(t, details.GetPayloads()[0], route.handlerNS, route.endpointKey)
			for ; stored != nil; stored = stored.GetCause() {
				if attributes := stored.GetEncodedAttributes(); attributes != nil {
					requireSealedBy(t, attributes, route.handlerNS, route.endpointKey)
					return
				}
			}
			t.Fatal("SDK failure had no sealed common attributes")
		})
	}
}

func (r protectedNexusRoute) dialDirectHandler(t *testing.T, workflowBacked bool) client.Client {
	t.Helper()
	key, err := crypto.NewCloudKey(t.Context(), r.endpointKey.URI.String())
	require.NoError(t, err)
	defaultPolicy := r.endpointKey
	registryOpts := []crypto.KEKRegistryOption{crypto.WithDefaultKey(key)}
	var endpointOpts []crypto.VaultOption
	var workflowKeyID string
	if workflowBacked {
		defaultPolicy = r.handlerKey
		workflowKey, err := crypto.NewCloudKey(t.Context(), defaultPolicy.URI.String())
		require.NoError(t, err)
		workflowKeyID = workflowKey.ID()
		registryOpts = []crypto.KEKRegistryOption{
			crypto.WithDefaultKey(workflowKey), crypto.WithKeyForNamespace(crypto.NexusEndpointKeyScope(r.endpoint), key),
		}
		endpointOpts = []crypto.VaultOption{crypto.WithKeyConfig(crypto.NexusEndpointKeyScope(r.endpoint), crypto.KeyConfig{Duration: r.endpointKey.Duration})}
	}
	registry, err := crypto.NewKEKRegistry(registryOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, registry.Close()) })
	vault, err := crypto.NewVault(registry, append(endpointOpts, crypto.WithBindingMode(crypto.BindingStrict),
		crypto.WithDefaultKeyConfig(crypto.KeyConfig{Duration: defaultPolicy.Duration}))...)
	require.NoError(t, err)
	dc := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), directNexusEnvelopeCodec{
		ctx: t.Context(), vault: vault, endpoint: r.endpoint, inputNamespace: r.callerNS, producerNamespace: r.handlerNS,
		endpointKeyID: key.ID(), workflowKeyID: workflowKeyID,
	})
	handler, err := client.DialContext(t.Context(), client.Options{
		HostPort: r.server, Namespace: r.handlerNS, DataConverter: dc,
		FailureConverter: directNexusFailureConverter{FailureConverter: temporal.GetDefaultFailureConverter(), dataConverter: dc},
	})
	require.NoError(t, err)
	t.Cleanup(handler.Close)
	return handler
}

// The default failure converter does not propagate serialization context to
// its data converter. Supply a context-aware failure converter for this route.
type directNexusFailureConverter struct {
	converter.FailureConverter
	dataConverter converter.DataConverter
}

func (c directNexusFailureConverter) WithSerializationContext(sc converter.SerializationContext) converter.FailureConverter {
	return temporal.NewDefaultFailureConverter(temporal.DefaultFailureConverterOptions{
		DataConverter: converter.WithDataConverterSerializationContext(c.dataConverter, sc), EncodeCommonAttributes: true,
	})
}

// The test codec opens A-bound input under E and seals Nexus outcomes under E
// with B binding. Backing Workflow payloads use B's separate default key.
type directNexusEnvelopeCodec struct {
	ctx                                         context.Context
	vault                                       *crypto.Vault
	endpoint, inputNamespace, producerNamespace string
	endpointKeyID, workflowKeyID                string
	serialization                               converter.SerializationContext
}

func (c directNexusEnvelopeCodec) WithSerializationContext(ctx converter.SerializationContext) converter.PayloadCodec {
	c.serialization = ctx
	return c
}

func (c directNexusEnvelopeCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	if len(payloads) == 0 {
		return payloads, nil
	}
	encryptor, _, err := c.encryptorForContext()
	if err != nil {
		return nil, err
	}
	return encryptor.Encode(payloads)
}

func (c directNexusEnvelopeCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	if len(payloads) == 0 {
		return payloads, nil
	}
	encryptor, keyID, err := c.encryptorForContext()
	if err != nil {
		return nil, err
	}
	for _, payload := range payloads {
		md := payload.GetMetadata()
		if string(md[codec.MetadataEncoding]) != codec.EncryptionEncoding ||
			string(md[codec.MetadataEncryptionKeyID]) != keyID || len(md[codec.MetadataEncryptionDEK]) == 0 {
			return nil, fmt.Errorf("SDK requires an envelope with key %q for %T", keyID, c.serialization)
		}
	}
	return encryptor.Decode(payloads)
}

func (c directNexusEnvelopeCodec) encryptorForContext() (*codec.Encryptor, string, error) {
	wire := directEnvelopeCipher{ctx: c.ctx, vault: c.vault, producerNamespace: c.producerNamespace}
	switch sc := c.serialization.(type) {
	case converter.NexusSerializationContext:
		if sc.Endpoint == c.endpoint {
			wire.expectedNamespace = c.inputNamespace
			if c.workflowKeyID != "" {
				wire.sealOpts = []crypto.SealOption{crypto.WithNexusEndpointKey(sc.Endpoint)}
			}
			return codec.NewEncryptor(wire), c.endpointKeyID, nil
		}
	case converter.WorkflowSerializationContext:
		if c.workflowKeyID != "" && sc.Namespace == c.producerNamespace {
			wire.expectedNamespace = c.producerNamespace
			return codec.NewEncryptor(wire), c.workflowKeyID, nil
		}
	}
	return nil, "", fmt.Errorf("SDK cannot serialize %T (%+v) on endpoint route %q", c.serialization, c.serialization, c.endpoint)
}

type directEnvelopeCipher struct {
	ctx                                  context.Context
	vault                                *crypto.Vault
	producerNamespace, expectedNamespace string
	sealOpts                             []crypto.SealOption
}

func (c directEnvelopeCipher) Encrypt(plaintext []byte) (*crypto.Message, error) {
	return c.vault.Seal(c.ctx, c.producerNamespace, plaintext, c.sealOpts...)
}

func (c directEnvelopeCipher) Decrypt(message *crypto.Message) ([]byte, error) {
	return c.vault.Open(c.ctx, message, crypto.ExpectNamespace(c.expectedNamespace))
}
