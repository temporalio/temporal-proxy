//go:build integration

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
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
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
	"go.temporal.io/proxy/pkg/codec"
)

func TestNexusHTTPMountAcrossNamespaces(t *testing.T) {
	addr := os.Getenv("NEXUS_CONTEXT_SERVER")
	if addr == "" {
		t.Skip("NEXUS_CONTEXT_SERVER must point at a local Temporal Server")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	suffix := uuid.NewString()[:8]
	callerNS, handlerNS := "http-caller-"+suffix, "http-handler-"+suffix
	const queue = "http-nexus-handler"
	const serviceName = "http-nexus-service"
	const token = "local-test-token"
	const recoveryToken = "local-recovery-token"

	direct, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: callerNS})
	require.NoError(t, err)
	t.Cleanup(direct.Close)
	for _, ns := range []string{callerNS, handlerNS} {
		_, err := direct.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		require.NoError(t, err)
	}
	callerPolicy := config.KeyPolicy{URI: testingKeyURIOf(t, 42), Duration: time.Hour}
	handlerPolicy := config.KeyPolicy{URI: testingKeyURIOf(t, 43), Duration: time.Hour}
	endpoints := []struct {
		name   string
		policy config.KeyPolicy
	}{
		{"http-blue-" + suffix, config.KeyPolicy{URI: testingKeyURIOf(t, 55), Duration: time.Hour}},
		{"http-green-" + suffix, config.KeyPolicy{URI: testingKeyURIOf(t, 66), Duration: time.Hour}},
	}
	keys := make(map[string]config.KeyPolicy, len(endpoints))
	for _, endpoint := range endpoints {
		_, err := direct.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpoint.name,
				Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNS, TaskQueue: queue},
				}},
			},
		})
		require.NoError(t, err)
		keys[endpoint.name] = endpoint.policy
	}

	makeConfig := func(authToken string) *config.Config {
		return &config.Config{
			Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
			Routing:   config.Routing{DefaultUpstream: "local"},
			Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: addr, Insecure: true}}},
			HTTP: config.HTTP{StandaloneNexus: config.StandaloneNexus{
				Listen: config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
				Connectors: []config.NexusConnector{{
					Name: "caller", PathPrefix: "/caller", Namespace: callerNS, Identity: "http-mount-test",
					Auth: &config.AuthConfig{StaticToken: &config.StaticTokenConfig{Token: authToken}},
				}},
			}},
			Encryption: config.Encryption{
				Enabled: true, Failures: true, NamespaceBinding: config.NamespaceBindingStrict,
				Default: &callerPolicy, Overrides: map[string]config.KeyPolicy{handlerNS: handlerPolicy},
				NexusEndpoints: keys,
			},
		}
	}
	producerProxy := dataplanetest.Start(t, makeConfig(token))
	readerProxy := dataplanetest.Start(t, makeConfig(token))
	require.NotEmpty(t, producerProxy.NexusHTTPAddr())
	require.NotEqual(t, producerProxy.Addr(), producerProxy.NexusHTTPAddr())
	require.NotEqual(t, producerProxy.NexusHTTPAddr(), readerProxy.NexusHTTPAddr())

	handler, err := client.DialContext(ctx, client.Options{
		HostPort:  producerProxy.Addr(),
		Namespace: handlerNS,
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				// Send worker replies through a proxy that never served the poll.
				switch method {
				case workflowservice.WorkflowService_RespondNexusTaskCompleted_FullMethodName,
					workflowservice.WorkflowService_RespondNexusTaskFailed_FullMethodName,
					workflowservice.WorkflowService_RespondWorkflowTaskCompleted_FullMethodName,
					workflowservice.WorkflowService_RespondActivityTaskCompleted_FullMethodName,
					workflowservice.WorkflowService_RespondActivityTaskFailed_FullMethodName:
					return readerProxy.Conn().Invoke(ctx, method, req, reply, opts...)
				default:
					return invoke(ctx, method, req, reply, cc, opts...)
				}
			}),
		}},
	})
	require.NoError(t, err)
	t.Cleanup(handler.Close)
	releaseActivity := make(chan struct{})
	standaloneActivity := func(ctx context.Context, in mountedHTTPInput) (string, error) {
		select {
		case <-releaseActivity:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if in.Fail {
			return "", temporal.NewNonRetryableApplicationError("backing activity test failure", "activity", nil, in.Value)
		}
		return in.Value, nil
	}
	updateOptions := func(in mountedHTTPInput) client.UpdateWorkflowOptions {
		return client.UpdateWorkflowOptions{
			WorkflowID: in.Value, UpdateID: in.Value, UpdateName: mountedHTTPUpdateName,
			Args: []any{in}, WaitForStage: client.WorkflowUpdateStageAccepted,
		}
	}
	svc := nexus.NewService(serviceName)
	require.NoError(t, svc.Register(
		nexus.NewSyncOperation("echo", func(_ context.Context, in mountedHTTPInput, _ nexus.StartOperationOptions) (string, error) {
			if in.Fail {
				return "", &nexus.OperationError{State: nexus.OperationStateFailed, Cause: temporal.NewNonRetryableApplicationError("sync test failure", "sync", nil, in.Value)}
			}
			return in.Value, nil
		}),
		nexus.NewSyncOperation("handler-failure", func(_ context.Context, in mountedHTTPInput, _ nexus.StartOperationOptions) (string, error) {
			return "", &nexus.HandlerError{Type: nexus.HandlerErrorTypeBadRequest, Cause: temporal.NewNonRetryableApplicationError("handler test failure", "handler", nil, in.Value)}
		}),
		temporalnexus.NewWorkflowRunOperation("workflow", mountedHTTPWorkflow,
			func(_ context.Context, in mountedHTTPInput, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
				return client.StartWorkflowOptions{ID: in.Value}, nil
			}),
		temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[mountedHTTPInput, string]{
			Name: "update",
			Start: func(ctx context.Context, nc temporalnexus.NexusClient, in mountedHTTPInput, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[string], error) {
				return temporalnexus.StartUpdateWorkflow[string](ctx, nc, updateOptions(in))
			},
		}),
		temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[mountedHTTPInput, string]{
			Name: "update-with-start",
			Start: func(ctx context.Context, nc temporalnexus.NexusClient, in mountedHTTPInput, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[string], error) {
				start := nc.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
					ID: in.Value, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
				}, mountedHTTPUpdateWorkflow)
				return temporalnexus.StartUpdateWithStartWorkflow[string](ctx, nc, client.UpdateWithStartWorkflowOptions{
					StartWorkflowOperation: start, UpdateOptions: updateOptions(in),
				})
			},
		}),
		temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[mountedHTTPInput, string]{
			Name: "activity",
			Start: func(ctx context.Context, nc temporalnexus.NexusClient, in mountedHTTPInput, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[string], error) {
				return temporalnexus.StartActivity(ctx, nc, client.StartActivityOptions{
					ID: in.Value, StartToCloseTimeout: time.Minute,
					RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
				}, standaloneActivity, in)
			},
		}),
	))
	w := worker.New(handler, queue, worker.Options{})
	w.RegisterNexusService(svc)
	w.RegisterWorkflow(mountedHTTPWorkflow)
	w.RegisterWorkflow(mountedHTTPUpdateWorkflow)
	w.RegisterActivity(standaloneActivity)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	httpClient := &http.Client{Timeout: 30 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	call := func(t *testing.T, method, path string, body any, bearer string, wantStatus int) []byte {
		t.Helper()
		var data []byte
		var err error
		if body != nil {
			data, err = json.Marshal(body)
			require.NoError(t, err)
		}
		address := readerProxy.NexusHTTPAddr()
		if method == http.MethodPost {
			address = producerProxy.NexusHTTPAddr()
		}
		request, err := http.NewRequestWithContext(ctx, method, "http://"+address+"/caller"+path, bytes.NewReader(data))
		require.NoError(t, err)
		if bearer != "" {
			request.Header.Set("Authorization", "Bearer "+bearer)
		}
		response, err := httpClient.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		data, err = io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, wantStatus, response.StatusCode, "%s %s: %s", method, path, data)
		return data
	}

	t.Run("listener-auth-and-namespace", func(t *testing.T) {
		call(t, http.MethodGet, "/operations", nil, "", http.StatusUnauthorized)
		body := map[string]any{"endpoint": endpoints[0].name, "service": serviceName, "operation": "echo", "namespace": handlerNS}
		call(t, http.MethodPost, "/operations/wrong-namespace", body, token, http.StatusBadRequest)
		delete(body, "namespace")
		body["completionCallbacks"] = []map[string]any{{"nexusHandler": map[string]string{"taskQueueName": queue, "service": serviceName, "operation": "echo"}}}
		call(t, http.MethodPost, "/operations/no-callbacks", body, token, http.StatusBadRequest)
	})
	t.Run("caller-crash-before-start-receipt", func(t *testing.T) {
		for _, endpoint := range endpoints {
			t.Run(endpoint.name, func(t *testing.T) {
				for _, scenario := range []struct {
					name         string
					forwardStart bool
				}{{"committed", true}, {"never-forwarded", false}} {
					t.Run(scenario.name, func(t *testing.T) {
						freshProxy := dataplanetest.Start(t, makeConfig(recoveryToken))
						testNexusStartResponseLoss(t, producerProxy.NexusHTTPAddr(), freshProxy.NexusHTTPAddr(),
							token, recoveryToken, endpoint.name, serviceName, handler, scenario.forwardStart)
					})
				}
			})
		}
	})

	for _, endpoint := range endpoints {
		for _, scenario := range []struct {
			name, operation  string
			fail             bool
			prestartWorkflow bool
		}{
			{name: "sync-success", operation: "echo"},
			{name: "sync-operation-failure", operation: "echo", fail: true},
			{name: "sync-handler-failure", operation: "handler-failure", fail: true},
			{name: "workflow-success", operation: "workflow"},
			{name: "workflow-failure", operation: "workflow", fail: true},
			{name: "update-success", operation: "update", prestartWorkflow: true},
			{name: "update-failure", operation: "update", fail: true, prestartWorkflow: true},
			{name: "update-with-start-new-success", operation: "update-with-start"},
			{name: "update-with-start-new-failure", operation: "update-with-start", fail: true},
			{name: "update-with-start-existing-success", operation: "update-with-start", prestartWorkflow: true},
			{name: "update-with-start-existing-failure", operation: "update-with-start", fail: true, prestartWorkflow: true},
			{name: "activity-success", operation: "activity"},
			{name: "activity-failure", operation: "activity", fail: true},
		} {
			t.Run(endpoint.name+"/"+scenario.name, func(t *testing.T) {
				id := uuid.NewString()
				var prestartedRunID string
				if scenario.prestartWorkflow {
					run, err := handler.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, mountedHTTPUpdateWorkflow)
					require.NoError(t, err)
					prestartedRunID = run.GetRunID()
					require.NotEmpty(t, prestartedRunID)
				}
				startBody := map[string]any{
					"endpoint": endpoint.name, "service": serviceName, "operation": scenario.operation,
					"input": mountedHTTPInput{Value: id, Fail: scenario.fail}, "scheduleToCloseTimeout": "45s",
				}
				path := "/operations/" + id
				var start []byte
				if scenario.operation == "workflow" {
					body, err := json.Marshal(startBody)
					require.NoError(t, err)
					receipt := runNexusRecoveryCaller(t, recoveryCallerRequest{Hold: true, HTTP: &recoveryHTTPCall{
						Method: http.MethodPost, URL: "http://" + producerProxy.NexusHTTPAddr() + "/caller" + path, Token: token, Body: body,
					}})
					require.Equal(t, http.StatusCreated, receipt.Status, "%s", receipt.Body)
					start = receipt.Body
				} else {
					start = call(t, http.MethodPost, path, startBody, token, http.StatusCreated)
				}
				started := new(workflowservice.StartNexusOperationExecutionResponse)
				require.NoError(t, protojson.Unmarshal(start, started))
				require.NotEmpty(t, started.GetRunId())
				query := "?noPayloadShorthand&runId=" + started.GetRunId()
				readOutcome := func(path string, status int) []byte {
					return call(t, http.MethodGet, path, nil, token, status)
				}

				switch scenario.operation {
				case "workflow", "update", "update-with-start", "activity":
					polling := call(t, http.MethodGet, path+"/poll"+query+"&waitStage=NEXUS_OPERATION_WAIT_STAGE_STARTED", nil, token, http.StatusOK)
					polled := new(workflowservice.PollNexusOperationExecutionResponse)
					require.NoError(t, protojson.Unmarshal(polling, polled))
					require.Equal(t, enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, polled.GetWaitStage())
					require.NotEmpty(t, polled.GetOperationToken())
					require.Nil(t, polled.GetOutcome())
				}
				switch scenario.operation {
				case "workflow":
					require.NoError(t, handler.SignalWorkflow(ctx, id, "", "release", scenario.fail))
					freshProxy := dataplanetest.Start(t, makeConfig(recoveryToken))
					readOutcome = func(path string, status int) []byte {
						return readNexusFromFreshCaller(t, freshProxy.NexusHTTPAddr(), path, recoveryToken, status)
					}
					t.Log("killed the Start caller while the operation was pending, read via another caller and a fresh proxy")
				case "update", "update-with-start":
					require.NoError(t, handler.SignalWorkflow(ctx, id, prestartedRunID, "release", true))
				case "activity":
					select {
					case releaseActivity <- struct{}{}:
					case <-ctx.Done():
						t.Fatal("timed out waiting for the backing Activity", ctx.Err())
					}
				}

				if scenario.fail {
					failure := readOutcome(path+"/poll"+query, http.StatusFailedDependency)
					assertHTTPNexusFailureDetail(t, failure, id)
					require.NotContains(t, string(failure), "Encoded failure")
				} else {
					result := readOutcome(path+"/poll"+query, http.StatusOK)
					polled := new(workflowservice.PollNexusOperationExecutionResponse)
					require.NoError(t, protojson.Unmarshal(result, polled))
					require.Equal(t, enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED, polled.GetWaitStage())
					require.Equal(t, endpoint.name, polled.GetPropagatedNexusSerializationContext().GetEndpoint())
					var decoded string
					require.NoError(t, converter.GetDefaultDataConverter().FromPayload(polled.GetResult(), &decoded))
					require.Equal(t, id, decoded)
				}

				described := new(workflowservice.DescribeNexusOperationExecutionResponse)
				require.NoError(t, protojson.Unmarshal(readOutcome(path+query+"&includeInput=true&includeOutcome=true", http.StatusOK), described))
				var decodedInput mountedHTTPInput
				require.NoError(t, converter.GetDefaultDataConverter().FromPayload(described.GetInput(), &decodedInput))
				require.Equal(t, mountedHTTPInput{Value: id, Fail: scenario.fail}, decodedInput)
				require.Equal(t, endpoint.name, described.GetInfo().GetEndpoint())
				if scenario.fail {
					requirePlainNexusDetail(t, described.GetFailure(), id)
				} else {
					var decoded string
					require.NoError(t, converter.GetDefaultDataConverter().FromPayload(described.GetResult(), &decoded))
					require.Equal(t, id, decoded)
				}

				raw, err := direct.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: callerNS, OperationId: id, RunId: started.GetRunId(), IncludeInput: true, IncludeOutcome: true,
				})
				require.NoError(t, err)
				requireSealedBy(t, raw.GetInput(), callerNS, endpoint.policy)
				if scenario.fail {
					var encoded *commonpb.Payload
					for failure := raw.GetFailure(); failure != nil && encoded == nil; failure = failure.GetCause() {
						encoded = failure.GetEncodedAttributes()
					}
					requireSealedBy(t, encoded, handlerNS, endpoint.policy)
				} else {
					requireSealedBy(t, raw.GetResult(), handlerNS, endpoint.policy)
					require.NotEqual(t, raw.GetInput().GetMetadata()[codec.MetadataEncryptionDEK], raw.GetResult().GetMetadata()[codec.MetadataEncryptionDEK])
				}
				if scenario.operation == "workflow" {
					history, err := direct.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
						Namespace: handlerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: id},
					})
					require.NoError(t, err)
					workflowStart := history.GetHistory().GetEvents()[0].GetWorkflowExecutionStartedEventAttributes()
					require.Equal(t, endpoint.name, workflowStart.GetPropagatedNexusSerializationContext().GetEndpoint())
					requireSealedBy(t, workflowStart.GetInput().GetPayloads()[0], handlerNS, handlerPolicy)
				}
				if scenario.operation == "update" || scenario.operation == "update-with-start" {
					description, err := direct.WorkflowService().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: handlerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: id},
					})
					require.NoError(t, err)
					info := description.GetWorkflowExecutionInfo()
					require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, info.GetStatus(), "the Update completes the Nexus operation while the Workflow is still running")
					if prestartedRunID != "" {
						require.Equal(t, prestartedRunID, info.GetExecution().GetRunId(), "the Update must use the existing Workflow run")
					}
				}
			})
		}
	}
}

type mountedHTTPInput struct {
	Value string
	Fail  bool
}

const mountedHTTPUpdateName = "echo"

func mountedHTTPUpdateWorkflow(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandler(ctx, mountedHTTPUpdateName, func(ctx workflow.Context, in mountedHTTPInput) (string, error) {
		var release bool
		workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
		if in.Fail {
			return "", temporal.NewNonRetryableApplicationError("backing update test failure", "update", nil, in.Value)
		}
		return in.Value, nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return false })
}

func mountedHTTPWorkflow(ctx workflow.Context, in mountedHTTPInput) (string, error) {
	var fail bool
	workflow.GetSignalChannel(ctx, "release").Receive(ctx, &fail)
	if fail {
		return "", temporal.NewNonRetryableApplicationError("backing workflow test failure", "workflow", nil, in.Value)
	}
	return in.Value, nil
}
