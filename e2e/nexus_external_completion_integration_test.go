//go:build integration

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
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
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
	"go.temporal.io/proxy/internal/nexuscompletion"
	"go.temporal.io/proxy/pkg/codec"
	"go.temporal.io/proxy/pkg/crypto"
)

func TestNexusExternalHTTPCompletionEndpointKeys(t *testing.T) {
	server := os.Getenv("NEXUS_CONTEXT_SERVER")
	serverHTTP := os.Getenv("NEXUS_CONTEXT_SERVER_HTTP")
	if server == "" || serverHTTP == "" || os.Getenv("NEXUS_CONTEXT_CALLBACKS") != "1" {
		t.Skip("start the local callback-enabled Server with run-e2e.sh")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	const sourceQueue, sourceService, sourceOperation = "external-source", "reports.v1", "export"
	const callbackQueue, callbackService, callbackOperation = "external-callback", "reports.callbacks", "complete"
	const recoveryToken = "external-recovery-test-token"
	suffix := uuid.NewString()[:8]
	callerNS, handlerNS := "external-caller-"+suffix, "external-handler-"+suffix
	completionURL, err := url.JoinPath("http://"+serverHTTP, "namespaces", callerNS, "nexus", "callback")
	require.NoError(t, err)

	dial := func(address, namespace string) client.Client {
		t.Helper()
		c, err := client.DialContext(ctx, client.Options{HostPort: address, Namespace: namespace})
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
	defaultKey := config.KeyPolicy{URI: testingKeyURIOf(t, 81), Duration: time.Hour}
	endpoints := []string{"external-blue-" + suffix, "external-green-" + suffix}
	keys := map[string]config.KeyPolicy{
		endpoints[0]: {URI: testingKeyURIOf(t, 82), Duration: time.Hour},
		endpoints[1]: {URI: testingKeyURIOf(t, 83), Duration: time.Hour},
	}
	for _, endpoint := range endpoints {
		_, err := admin.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{Name: endpoint, Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNS, TaskQueue: sourceQueue}},
			}},
		})
		require.NoError(t, err)
	}
	proxyConfig := func() *config.Config {
		return &config.Config{
			Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
			Routing:   config.Routing{DefaultUpstream: "local"},
			Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: server, Insecure: true}}},
			Encryption: config.Encryption{Enabled: true, Failures: true, NamespaceBinding: config.NamespaceBindingStrict,
				Default: &defaultKey, NexusEndpoints: keys},
			HTTP: config.HTTP{StandaloneNexus: config.StandaloneNexus{
				Listen: config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
				Connectors: []config.NexusConnector{{Name: "caller", PathPrefix: "/caller", Namespace: callerNS,
					Auth: &config.AuthConfig{StaticToken: &config.StaticTokenConfig{Token: recoveryToken}}}},
			}},
		}
	}
	producerProxy := dataplanetest.Start(t, proxyConfig())
	readerProxy := dataplanetest.Start(t, proxyConfig())
	handler := dial(producerProxy.Addr(), handlerNS)
	callbackClient := dial(readerProxy.Addr(), callerNS)

	// The fake provider only knows the public input and its job ID. The handler
	// keeps the invocation, endpoint, and original completion token separately.
	var providerMu sync.Mutex
	providerCalls := make(map[string]int)
	countProviderCalls := func(input string) int {
		providerMu.Lock()
		defer providerMu.Unlock()
		return providerCalls[input]
	}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var input string
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&input) != nil || input == "" {
			http.Error(w, "invalid job", http.StatusBadRequest)
			return
		}
		providerMu.Lock()
		providerCalls[input]++
		providerMu.Unlock()
		_ = json.NewEncoder(w).Encode("job-" + input)
	}))
	t.Cleanup(provider.Close)
	startedJobs := make(chan externalExportJob, 2)
	source := nexus.NewService(sourceService)
	require.NoError(t, source.Register(&externalExportOperation{operation: sourceOperation, provider: provider.URL,
		completionURL: completionURL, startedJobs: startedJobs}))
	sourceWorker := worker.New(handler, sourceQueue, worker.Options{})
	sourceWorker.RegisterNexusService(source)
	require.NoError(t, sourceWorker.Start())
	stopSourceWorker := sync.OnceFunc(sourceWorker.Stop)
	t.Cleanup(stopSourceWorker)

	type notification struct {
		requestID, namespace string
		request              temporalnexus.OnCompleteRequest[string, string]
	}
	notifications := make(chan notification, 4)
	attempts := make(map[string]int)
	targetService := nexus.NewService(callbackService)
	require.NoError(t, targetService.Register(nexus.NewSyncOperation(callbackOperation,
		func(ctx context.Context, in temporalnexus.OnCompleteRequest[string, string], options nexus.StartOperationOptions) (temporalnexus.OnCompleteResponse, error) {
			// Limit concurrent Nexus handlers on this worker so the attempt map is worker-local.
			attempts[options.RequestID]++
			notifications <- notification{requestID: options.RequestID, namespace: temporalnexus.GetOperationInfo(ctx).Namespace, request: in}
			if attempts[options.RequestID] == 1 {
				return temporalnexus.OnCompleteResponse{}, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "retry delivery")
			}
			return temporalnexus.OnCompleteResponse{}, nil
		})))
	targetWorker := worker.New(callbackClient, callbackQueue, worker.Options{
		MaxConcurrentNexusTaskExecutionSize: 1,
		NexusCompletionSourceOperations: []worker.NexusCompletionSourceOperation{
			{Service: callbackService, Operation: callbackOperation},
		},
	})
	targetWorker.RegisterNexusService(targetService)
	require.NoError(t, targetWorker.Start())
	t.Cleanup(targetWorker.Stop)

	plain := converter.GetDefaultDataConverter()
	for _, endpoint := range endpoints {
		for _, scenario := range []struct {
			name        string
			failed      bool
			beforeStart bool
		}{
			{name: "success"},
			{name: "failure", failed: true},
			{name: "success-before-ack", beforeStart: true},
		} {
			t.Run(endpoint+"/"+scenario.name, func(t *testing.T) {
				id := uuid.NewString()
				sourceData, outcome := "callback data "+id, "provider outcome "+id
				sourcePayload, err := plain.ToPayload(sourceData)
				require.NoError(t, err)
				receipt := runNexusRecoveryCaller(t, recoveryCallerRequest{Hold: true, Start: &recoverySDKStart{
					Address: producerProxy.Addr(), Namespace: callerNS, Endpoint: endpoint, Service: sourceService,
					Operation: sourceOperation, ID: id, Input: id,
					Callback: client.NexusCompletionCallback{TaskQueue: callbackQueue, Service: callbackService,
						Operation: callbackOperation, SourceContext: sourcePayload},
				}})
				runID := receipt.RunID
				require.NotEmpty(t, runID)
				var job externalExportJob
				select {
				case job = <-startedJobs:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				invocation := job.invocation
				acknowledge := sync.OnceFunc(func() { close(job.acknowledge) })
				defer acknowledge()
				require.Equal(t, handlerNS, invocation.ProducerNamespace)
				require.Equal(t, endpoint, invocation.Endpoint)
				require.Equal(t, "job-"+id, invocation.OperationToken)
				if !scenario.beforeStart {
					acknowledge()
					state, err := admin.WorkflowService().PollNexusOperationExecution(ctx, &workflowservice.PollNexusOperationExecutionRequest{
						Namespace: callerNS, OperationId: id, RunId: runID, WaitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
					})
					require.NoError(t, err)
					require.Equal(t, invocation.OperationToken, state.GetOperationToken())
					require.Nil(t, state.GetOutcome())
				}

				payload, err := plain.ToPayload(outcome)
				require.NoError(t, err)
				var result *commonpb.Payload
				var failure *failurepb.Failure
				if !scenario.failed {
					result = payload
				} else {
					failure = &failurepb.Failure{Message: "provider failed", Cause: &failurepb.Failure{Message: "external error " + id,
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
							Type: "ExportFailed", NonRetryable: true, Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{payload}},
						}},
					}}
				}
				vault := externalCompletionVault(t, ctx, endpoint, keys[endpoint], defaultKey, true)
				unknown := invocation
				unknown.Endpoint = "unconfigured-endpoint"
				_, err = nexuscompletion.Prepare(ctx, vault, unknown, result, failure)
				require.ErrorContains(t, err, "no encryption key configured")
				_, err = nexuscompletion.Prepare(ctx, vault, invocation, result, failure)
				require.ErrorIs(t, err, errExternalTransientKey)
				pending, err := admin.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
				})
				require.NoError(t, err)
				require.Nil(t, pending.GetOutcome(), "sealing failure must not submit a result under the default key")
				if scenario.beforeStart {
					require.Empty(t, pending.GetInfo().GetOperationToken(), "worker acknowledgement must still be held")
				}
				prepared, err := nexuscompletion.Prepare(ctx, vault, invocation, result, failure)
				require.NoError(t, err)
				// The first HTTP attempt reaches the real server. Drop the successful
				// acknowledgement locally, then send the same prepared bytes again.
				transport := &lostExternalCompletionAck{underlying: http.DefaultTransport}
				completionClient := &http.Client{Transport: transport, Timeout: 10 * time.Second}
				require.ErrorIs(t, prepared.Send(ctx, completionClient), errExternalLostAck)
				first, err := admin.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
				})
				require.NoError(t, err)
				require.NotNil(t, first.GetOutcome(), "server must have persisted the outcome before acknowledging")
				require.Equal(t, invocation.OperationToken, first.GetInfo().GetOperationToken())
				acknowledge()
				var rejected *nexuscompletion.HTTPStatusError
				require.ErrorAs(t, prepared.Send(ctx, completionClient), &rejected)
				require.Equal(t, http.StatusBadRequest, rejected.StatusCode)
				require.Equal(t, []int{http.StatusOK, http.StatusBadRequest}, transport.status)
				require.Len(t, transport.bodies, 2)
				require.Equal(t, transport.bodies[0], transport.bodies[1])
				require.NotContains(t, string(transport.bodies[0]), outcome)

				var stored *workflowservice.DescribeNexusOperationExecutionResponse
				require.EventuallyWithT(t, func(check *assert.CollectT) {
					var err error
					stored, err = admin.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
						Namespace: callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
					})
					require.NoError(check, err)
					require.Len(check, stored.GetCompletionCallbacks(), 1)
					info := stored.GetCompletionCallbacks()[0].GetInfo()
					require.Equal(check, enumspb.CALLBACK_STATE_SUCCEEDED, info.GetState())
					require.EqualValues(check, 2, info.GetAttempt())
				}, 12*time.Second, 50*time.Millisecond)
				require.Equal(t, endpoint, stored.GetInfo().GetEndpoint())
				require.True(t, proto.Equal(first.GetResult(), stored.GetResult()))
				require.True(t, proto.Equal(first.GetFailure(), stored.GetFailure()))
				assertExternalSeal(t, vault, ctx, stored.GetCompletionCallbacks()[0].GetInfo().GetCallback().GetNexusHandler().GetSourceContext(), callerNS, defaultKey, nil)
				path := "/operations/" + id
				query := "?runId=" + runID + "&noPayloadShorthand"
				freshProxy := dataplanetest.Start(t, proxyConfig())
				readHTTP := func(path string, status int) []byte {
					return readNexusFromFreshCaller(t, freshProxy.NexusHTTPAddr(), path, recoveryToken, status)
				}
				described := new(workflowservice.DescribeNexusOperationExecutionResponse)
				require.NoError(t, protojson.Unmarshal(readHTTP(path+query+"&includeOutcome=true", http.StatusOK), described))
				require.Equal(t, endpoint, described.GetInfo().GetEndpoint())
				if !scenario.failed {
					assertExternalSeal(t, vault, ctx, stored.GetResult(), handlerNS, keys[endpoint], payload)
					require.True(t, proto.Equal(payload, described.GetResult()))
					polled := new(workflowservice.PollNexusOperationExecutionResponse)
					require.NoError(t, protojson.Unmarshal(readHTTP(path+"/poll"+query, http.StatusOK), polled))
					require.True(t, proto.Equal(payload, polled.GetResult()))
					require.Equal(t, endpoint, polled.GetPropagatedNexusSerializationContext().GetEndpoint())
					recovered := runNexusRecoveryCaller(t, recoveryCallerRequest{Read: &recoverySDKRead{
						Address: freshProxy.Addr(), Namespace: callerNS, ID: id, RunID: runID,
					}})
					require.Equal(t, outcome, recovered.Result)
					require.Equal(t, converter.NexusSerializationContext{
						Endpoint: endpoint, Service: sourceService, Operation: sourceOperation,
					}, recovered.OutcomeContext)
				} else {
					cause := stored.GetFailure().GetCause()
					require.NotNil(t, cause)
					require.Equal(t, codec.EncodedFailureMessage, cause.GetMessage())
					assertExternalSeal(t, vault, ctx, stored.GetFailure().GetEncodedAttributes(), handlerNS, keys[endpoint], nil)
					assertExternalSeal(t, vault, ctx, cause.GetEncodedAttributes(), handlerNS, keys[endpoint], nil)
					assertExternalSeal(t, vault, ctx, cause.GetApplicationFailureInfo().GetDetails().GetPayloads()[0], handlerNS, keys[endpoint], payload)
					describedCause := described.GetFailure().GetCause()
					require.Equal(t, "external error "+id, describedCause.GetMessage())
					var details string
					require.NoError(t, plain.FromPayloads(describedCause.GetApplicationFailureInfo().GetDetails(), &details))
					require.Equal(t, outcome, details)
					body := readHTTP(path+"/poll"+query, http.StatusFailedDependency)
					require.Contains(t, string(body), "external error "+id)
					require.NotContains(t, string(body), codec.EncodedFailureMessage)
				}

				var requestID string
				for range 2 {
					select {
					case got := <-notifications:
						require.Equal(t, callerNS, got.namespace)
						require.NotEmpty(t, got.requestID)
						if requestID != "" {
							require.Equal(t, requestID, got.requestID)
						}
						requestID = got.requestID
						require.NotNil(t, got.request.SourceContext)
						require.Equal(t, sourceData, *got.request.SourceContext)
						require.NotNil(t, got.request.Source)
						tuple, ok := got.request.Source.Kind.(temporalnexus.CompletionSourceKindNexus)
						require.True(t, ok)
						require.Equal(t, temporalnexus.NexusCompletionSource{Endpoint: endpoint, Service: sourceService, Operation: sourceOperation, OperationID: id}, tuple.Value)
						if !scenario.failed {
							require.Equal(t, temporalnexus.OnCompleteRequestResultSuccess[string]{Value: outcome}, got.request.Result)
						} else {
							failed, ok := got.request.Result.(temporalnexus.OnCompleteRequestResultFailure[string])
							require.True(t, ok)
							var app *temporal.ApplicationError
							err := failed.Value
							for err != nil {
								if elem, ok := err.(*temporal.ApplicationError); ok && elem.Type() == "ExportFailed" {
									app = elem
									break
								}
								err = errors.Unwrap(err)
							}
							require.NotNil(t, app)
							var gotDetails string
							require.NoError(t, app.Details(&gotDetails))
							require.Equal(t, outcome, gotDetails)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				require.Empty(t, notifications)
				t.Log("killed the SDK starter before completion, recovered the sealed outcome via a new HTTP caller and fresh proxy, and verified retry and replay")
			})
		}
	}

	newRecoveryFixture := func(t *testing.T) externalStartRecovery {
		const readToken = "external-replacement-caller-token"
		readerConfig := proxyConfig()
		readerConfig.HTTP.StandaloneNexus.Connectors[0].Auth.StaticToken.Token = readToken
		reader := dataplanetest.Start(t, readerConfig)
		return externalStartRecovery{
			producer: producerProxy.NexusHTTPAddr(), reader: reader.NexusHTTPAddr(), startToken: recoveryToken, readToken: readToken,
			callerNS: callerNS, handlerNS: handlerNS, service: sourceService, operation: sourceOperation,
			admin: admin.WorkflowService(), jobs: startedJobs, providerCalls: countProviderCalls,
		}
	}
	t.Run("caller-crash-before-start-receipt", func(t *testing.T) {
		fixture := newRecoveryFixture(t)
		for _, endpoint := range endpoints {
			for _, scenario := range []struct {
				name              string
				forwardStart      bool
				completeBeforeAck bool
			}{
				{name: "committed", forwardStart: true},
				{name: "committed-completion-before-ack", forwardStart: true, completeBeforeAck: true},
				{name: "never-forwarded"},
			} {
				t.Run(endpoint+"/"+scenario.name, func(t *testing.T) {
					key := keys[endpoint]
					vault := externalCompletionVault(t, ctx, endpoint, key, defaultKey, false)
					fixture.testLostStart(t, endpoint, vault, key, scenario.forwardStart, scenario.completeBeforeAck)
				})
			}
		}
	})
	t.Run("worker-crash-before-start-ack", func(t *testing.T) {
		// Give the worker subprocesses exclusive ownership of the source queue.
		stopSourceWorker()
		fixture := newRecoveryFixture(t)
		workerConfig := externalWorkerConfig{
			Address: producerProxy.Addr(), Namespace: handlerNS, Queue: sourceQueue,
			Service: sourceService, Operation: sourceOperation, CompletionURL: completionURL,
		}
		for _, endpoint := range endpoints {
			for _, scenario := range []struct {
				name          string
				providerDedup bool
			}{
				{name: "provider-creates-each-request"},
				{name: "provider-deduplicates-request-id", providerDedup: true},
			} {
				t.Run(endpoint+"/"+scenario.name, func(t *testing.T) {
					key := keys[endpoint]
					vault := externalCompletionVault(t, ctx, endpoint, key, defaultKey, false)
					fixture.testWorkerCrash(t, endpoint, vault, key, workerConfig, readerProxy.Addr(), scenario.providerDedup)
				})
			}
		}
	})
}

type externalExportOperation struct {
	nexus.UnimplementedOperation[string, string]
	operation, provider, completionURL string
	startedJobs                        chan<- externalExportJob
}

type externalExportJob struct {
	invocation  nexuscompletion.Invocation
	acknowledge chan struct{}
}

func (o *externalExportOperation) Name() string { return o.operation }

func (o *externalExportOperation) Start(ctx context.Context, input string, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[string], error) {
	// Server gives worker targets temporal://system. This local adapter is
	// explicitly configured to send the same invocation token to Server's real HTTP endpoint.
	if options.CallbackURL != "temporal://system" {
		return nil, errors.New("unexpected worker callback scheme")
	}
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.provider, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Idempotency-Key", options.RequestID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("provider rejected the job: %d", resp.StatusCode)
	}
	var jobID string
	if err := json.NewDecoder(resp.Body).Decode(&jobID); err != nil {
		return nil, err
	}
	info := temporalnexus.GetOperationInfo(ctx)
	headers := make(http.Header, len(options.CallbackHeader))
	for key, value := range options.CallbackHeader {
		headers.Set(key, value)
	}
	job := externalExportJob{
		invocation: nexuscompletion.Invocation{ProducerNamespace: info.Namespace, Endpoint: info.Endpoint,
			CallbackURL: o.completionURL, CallbackHeaders: headers, OperationToken: jobID, StartTime: time.Now()},
		acknowledge: make(chan struct{}),
	}
	select {
	case o.startedJobs <- job:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-job.acknowledge:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &nexus.HandlerStartOperationResultAsync{OperationToken: jobID}, nil
}

var errExternalTransientKey = errors.New("simulated transient endpoint key failure")

type transientExternalKEK struct {
	crypto.KEK
	failed bool
}

func (k *transientExternalKEK) Encrypt(ctx context.Context, ns string, dek []byte) ([]byte, error) {
	if !k.failed {
		k.failed = true
		return nil, errExternalTransientKey
	}
	return k.KEK.Encrypt(ctx, ns, dek)
}

func externalCompletionVault(t *testing.T, ctx context.Context, endpoint string, policy, fallback config.KeyPolicy, withTransientFailure bool) *crypto.Vault {
	t.Helper()
	key, err := crypto.NewCloudKey(ctx, policy.URI.String())
	require.NoError(t, err)
	defaultKEK, err := crypto.NewCloudKey(ctx, fallback.URI.String())
	require.NoError(t, err)
	scope := crypto.NexusEndpointKeyScope(endpoint)
	var endpointKEK crypto.KEK = key
	if withTransientFailure {
		endpointKEK = &transientExternalKEK{KEK: key}
	}
	registry, err := crypto.NewKEKRegistry(crypto.WithDefaultKey(defaultKEK), crypto.WithKeyForNamespace(scope, endpointKEK))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, registry.Close()) })
	vault, err := crypto.NewVault(registry, crypto.WithBindingMode(crypto.BindingStrict),
		crypto.WithDefaultKeyConfig(crypto.KeyConfig{Duration: fallback.Duration}),
		crypto.WithKeyConfig(scope, crypto.KeyConfig{Duration: policy.Duration}))
	require.NoError(t, err)
	return vault
}

func assertExternalSeal(t *testing.T, vault *crypto.Vault, ctx context.Context, p *commonpb.Payload, ns string, policy config.KeyPolicy, want *commonpb.Payload) {
	t.Helper()
	md := p.GetMetadata()
	require.Equal(t, codec.EncryptionEncoding, string(md[codec.MetadataEncoding]))
	require.Equal(t, "base64key://"+policy.URI.Host, string(md[codec.MetadataEncryptionKeyID]))
	require.Equal(t, ns, string(md[codec.MetadataEncryptionNamespace]))
	opened, err := vault.Open(ctx, &crypto.Message{Ciphertext: p.GetData(), Bound: true, Namespace: ns,
		KeyMaterial: &crypto.DEKMaterial{KEKID: string(md[codec.MetadataEncryptionKeyID]), EncryptedDEK: string(md[codec.MetadataEncryptionDEK])}}, crypto.ExpectNamespace(ns))
	require.NoError(t, err)
	original := new(commonpb.Payload)
	require.NoError(t, proto.Unmarshal(opened, original))
	require.NotEqual(t, codec.EncryptionEncoding, string(original.GetMetadata()[codec.MetadataEncoding]), "a single open must remove the endpoint envelope")
	if want != nil {
		require.True(t, proto.Equal(want, original))
	}
}

var errExternalLostAck = errors.New("simulated lost completion acknowledgement")

type lostExternalCompletionAck struct {
	underlying http.RoundTripper
	status     []int
	bodies     [][]byte
}

func (t *lostExternalCompletionAck) RoundTrip(req *http.Request) (*http.Response, error) {
	copyBody, err := req.GetBody()
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(copyBody)
	copyBody.Close()
	if err != nil {
		return nil, err
	}
	t.bodies = append(t.bodies, body)
	resp, err := t.underlying.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	t.status = append(t.status, resp.StatusCode)
	if len(t.status) == 1 && resp.StatusCode == http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, errExternalLostAck
	}
	return resp, nil
}
