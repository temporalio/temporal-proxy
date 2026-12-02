//go:build integration

package e2e

import (
	"context"
	"os"
	"strings"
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
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
	"go.temporal.io/proxy/pkg/codec"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNexusContextAcrossNamespaces(t *testing.T) {
	addr := os.Getenv("NEXUS_CONTEXT_SERVER")
	if addr == "" {
		t.Skip("NEXUS_CONTEXT_SERVER must point at a local Temporal Server")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	suffix := uuid.NewString()[:8]
	callerNS, handlerNS := "caller-"+suffix, "handler-"+suffix
	endpoints := []string{"context-blue-" + suffix, "context-green-" + suffix}
	const queue = "context-handler"
	const serviceName = "context-service"

	dial := func(host, namespace string) client.Client {
		c, err := client.DialContext(ctx, client.Options{HostPort: host, Namespace: namespace})
		require.NoError(t, err)
		t.Cleanup(c.Close)
		return c
	}

	direct := dial(addr, callerNS)
	for _, ns := range []string{callerNS, handlerNS} {
		_, err := direct.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		})
		require.NoError(t, err)
	}
	for _, endpoint := range endpoints {
		_, err := direct.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpoint,
				Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{Namespace: handlerNS, TaskQueue: queue},
				}},
			},
		})
		require.NoError(t, err)
	}

	policy := func(key byte) config.KeyPolicy {
		return config.KeyPolicy{URI: testingKeyURIOf(t, key), Duration: time.Hour}
	}
	defaultPolicy, bluePolicy, greenPolicy := policy(42), policy(55), policy(66)
	fixture := dataplanetest.Start(t, &config.Config{
		Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
		Routing:   config.Routing{DefaultUpstream: "local"},
		Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: addr, Insecure: true}}},
		Encryption: config.Encryption{
			Enabled: true, Failures: true, NamespaceBinding: config.NamespaceBindingStrict,
			Default: &defaultPolicy, NexusEndpoints: map[string]config.KeyPolicy{
				endpoints[0]: bluePolicy, endpoints[1]: greenPolicy,
			},
		},
	})
	caller := dial(fixture.Addr(), callerNS)
	handler := dial(fixture.Addr(), handlerNS)
	// Simulate an older handler for one operation without changing payload production.
	versionedHandler, err := client.DialContext(ctx, client.Options{
		HostPort: fixture.Addr(), Namespace: handlerNS,
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if completion, ok := req.(*workflowservice.RespondNexusTaskCompletedRequest); ok && completion.GetPropagatedNexusSerializationContext().GetOperation() == "legacy" {
					copy := proto.CloneOf(completion)
					copy.PropagatedNexusSerializationContext = nil
					req = copy
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}),
		}},
	})
	require.NoError(t, err)
	t.Cleanup(versionedHandler.Close)
	pending := make(chan activity.Info, 1)
	detachedActivity := func(ctx context.Context, input string) (string, error) {
		activity.RecordHeartbeat(ctx, input)
		pending <- activity.GetInfo(ctx)
		return "", activity.ErrResultPending
	}
	detachedOptions := temporalnexus.TemporalOperationOptions[string, string]{
		Name: "detached",
		Start: func(ctx context.Context, nc temporalnexus.NexusClient, input string, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[string], error) {
			return temporalnexus.StartActivity(ctx, nc, client.StartActivityOptions{
				ID: input, StartToCloseTimeout: time.Minute, HeartbeatTimeout: 30 * time.Second,
				RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
			}, detachedActivity, input)
		},
	}
	updateOp := temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[string, string]{
		Name: "update",
		Start: func(ctx context.Context, nc temporalnexus.NexusClient, input string, _ temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[string], error) {
			return temporalnexus.StartUpdateWorkflow[string](ctx, nc, client.UpdateWorkflowOptions{
				WorkflowID: input, UpdateID: input, UpdateName: "echo", Args: []any{input}, WaitForStage: client.WorkflowUpdateStageAccepted,
			})
		},
	})
	service := nexus.NewService(serviceName)
	require.NoError(t, service.Register(
		nexus.NewSyncOperation("sync", func(_ context.Context, input string, _ nexus.StartOperationOptions) (string, error) {
			return input, nil
		}),
		nexus.NewSyncOperation("legacy", func(_ context.Context, input string, _ nexus.StartOperationOptions) (string, error) {
			return input, nil
		}),
		nexus.NewSyncOperation("operation-failure", func(_ context.Context, input string, _ nexus.StartOperationOptions) (string, error) {
			return "", &nexus.OperationError{State: nexus.OperationStateFailed, Cause: temporal.NewNonRetryableApplicationError("operation failed", "operation", nil, input)}
		}),
		nexus.NewSyncOperation("handler-failure", func(_ context.Context, input string, _ nexus.StartOperationOptions) (string, error) {
			return "", &nexus.HandlerError{Type: nexus.HandlerErrorTypeBadRequest, Cause: temporal.NewNonRetryableApplicationError("handler failed", "handler", nil, input)}
		}),
		temporalnexus.NewWorkflowRunOperation("workflow", contextBackingWorkflow,
			func(_ context.Context, input string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
				return client.StartWorkflowOptions{ID: input}, nil
			}),
		temporalnexus.NewWorkflowRunOperation("workflow-continue", contextBackingWorkflow,
			func(_ context.Context, input string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
				return client.StartWorkflowOptions{ID: input}, nil
			}),
		temporalnexus.MustNewTemporalOperation(detachedOptions),
		temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[string, string]{
			Name: "detached-failure", Start: detachedOptions.Start,
		}),
		updateOp,
	))
	handlerWorker := worker.New(versionedHandler, queue, worker.Options{})
	handlerWorker.RegisterNexusService(service)
	handlerWorker.RegisterWorkflow(contextBackingWorkflow)
	handlerWorker.RegisterWorkflow(contextUpdateWorkflow)
	handlerWorker.RegisterActivity(detachedActivity)
	require.NoError(t, handlerWorker.Start())
	t.Cleanup(handlerWorker.Stop)

	assertSealed := func(t *testing.T, p *commonpb.Payload, ns string, policy config.KeyPolicy) {
		t.Helper()
		require.Equal(t, codec.EncryptionEncoding, string(p.GetMetadata()[codec.MetadataEncoding]))
		require.Equal(t, "base64key://"+policy.URI.Host, string(p.GetMetadata()[codec.MetadataEncryptionKeyID]))
		require.Equal(t, ns, string(p.GetMetadata()[codec.MetadataEncryptionNamespace]))
	}

	type call struct {
		endpoint, operation string
		key                 config.KeyPolicy
	}
	for _, tc := range []call{
		{endpoints[0], "sync", bluePolicy},
		{endpoints[1], "sync", greenPolicy},
		{endpoints[0], "operation-failure", bluePolicy},
		{endpoints[0], "legacy", bluePolicy},
		{endpoints[1], "handler-failure", greenPolicy},
		{endpoints[1], "workflow", greenPolicy},
		{endpoints[0], "workflow", bluePolicy},
		{endpoints[0], "workflow-continue", bluePolicy},
		{endpoints[0], "detached", bluePolicy},
		{endpoints[1], "detached", greenPolicy},
		{endpoints[0], "detached-failure", bluePolicy},
		{endpoints[1], "update", greenPolicy},
	} {
		t.Run(tc.operation+"/"+tc.endpoint, func(t *testing.T) {
			id := uuid.NewString()
			input := id
			if tc.operation == "workflow" && tc.endpoint == endpoints[0] {
				input = "fail-" + id
			}
			if tc.operation == "workflow-continue" {
				input = "continue-" + id
			}
			if tc.operation == "update" {
				_, err := handler.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: input, TaskQueue: queue}, contextUpdateWorkflow)
				require.NoError(t, err)
			}
			nc, err := caller.NewNexusClient(client.NexusClientOptions{Endpoint: tc.endpoint, Service: serviceName})
			require.NoError(t, err)
			h, err := nc.ExecuteOperation(ctx, tc.operation, input, client.StartNexusOperationOptions{
				ID: id, ScheduleToCloseTimeout: 35 * time.Second,
			})
			require.NoError(t, err)
			if strings.HasPrefix(tc.operation, "detached") {
				readHeartbeat := func() *commonpb.Payload {
					desc, err := direct.WorkflowService().DescribeActivityExecution(ctx, &workflowservice.DescribeActivityExecutionRequest{
						Namespace: handlerNS, ActivityId: input, IncludeHeartbeatDetails: true,
					})
					require.NoError(t, err)
					details := desc.GetInfo().GetHeartbeatDetails().GetPayloads()
					require.Len(t, details, 1)
					return details[0]
				}
				var info activity.Info
				select {
				case info = <-pending:
				case <-ctx.Done():
					t.Fatal("timed out waiting for detached activity")
				}
				require.Equal(t, &converter.NexusSerializationContext{Endpoint: tc.endpoint, Service: serviceName, Operation: tc.operation}, info.NexusSerializationContext)
				workerHeartbeat := readHeartbeat()
				assertSealed(t, workerHeartbeat, handlerNS, tc.key)
				if tc.endpoint == endpoints[0] {
					require.NoError(t, handler.RecordActivityHeartbeatWithOptions(ctx, client.RecordActivityHeartbeatOptions{
						TaskToken: info.TaskToken, Details: []any{"token-heartbeat"}, NexusSerializationContext: info.NexusSerializationContext,
					}))
					heartbeat := readHeartbeat()
					assertSealed(t, heartbeat, handlerNS, tc.key)
					require.NotEqual(t, workerHeartbeat.GetData(), heartbeat.GetData())
					completion := client.CompleteActivityOptions{
						TaskToken: info.TaskToken, Result: input, NexusSerializationContext: info.NexusSerializationContext,
					}
					if tc.operation == "detached-failure" {
						completion.Result = nil
						completion.Err = temporal.NewNonRetryableApplicationError("detached failure", "activity", nil, input)
					}
					require.NoError(t, handler.CompleteActivityWithOptions(ctx, completion))
				} else {
					require.NoError(t, handler.RecordActivityHeartbeatByIDWithOptions(ctx, client.RecordActivityHeartbeatByIDOptions{
						Namespace: handlerNS, ActivityID: info.ActivityID, RunID: info.ActivityRunID,
						Details: []any{"id-heartbeat"}, NexusSerializationContext: info.NexusSerializationContext,
					}))
					heartbeat := readHeartbeat()
					assertSealed(t, heartbeat, handlerNS, tc.key)
					require.NotEqual(t, workerHeartbeat.GetData(), heartbeat.GetData())
					require.NoError(t, handler.CompleteActivityByActivityIDWithOptions(ctx, client.CompleteActivityByActivityIDOptions{
						Namespace: handlerNS, ActivityID: info.ActivityID, ActivityRunID: info.ActivityRunID,
						Result: input, NexusSerializationContext: info.NexusSerializationContext,
					}))
				}
			}
			var result string
			err = h.Get(ctx, &result)
			failed := strings.HasSuffix(tc.operation, "-failure") || strings.HasPrefix(input, "fail-")
			if failed {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "Encoded failure")
			} else {
				require.NoError(t, err)
				require.Equal(t, strings.TrimPrefix(input, "continue-"), result)
			}
			persisted, err := direct.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
				Namespace: callerNS, OperationId: h.GetID(), RunId: h.GetRunID(), IncludeInput: true, IncludeOutcome: true,
			})
			require.NoError(t, err)
			assertSealed(t, persisted.GetInput(), callerNS, tc.key)
			if failed {
				var sealed *commonpb.Payload
				for f := persisted.GetFailure(); f != nil; f = f.GetCause() {
					sealed = f.GetEncodedAttributes()
					if sealed != nil {
						break
					}
				}
				assertSealed(t, sealed, handlerNS, tc.key)
			} else {
				want := tc.key
				if tc.operation == "legacy" {
					want = defaultPolicy
				}
				assertSealed(t, persisted.GetResult(), handlerNS, want)
				require.NotEqual(t, persisted.GetInput().GetMetadata()[codec.MetadataEncryptionDEK],
					persisted.GetResult().GetMetadata()[codec.MetadataEncryptionDEK],
					"caller and handler have distinct DEK slots even when they share an endpoint KEK")
			}
			if strings.HasPrefix(tc.operation, "workflow") {
				req := &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: handlerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: input},
					HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
				}
				history, err := direct.WorkflowService().GetWorkflowExecutionHistory(ctx, req)
				require.NoError(t, err)
				started := history.GetHistory().GetEvents()[0].GetWorkflowExecutionStartedEventAttributes()
				require.Equal(t, tc.endpoint, started.GetPropagatedNexusSerializationContext().GetEndpoint())
				assertSealed(t, started.GetInput().GetPayloads()[0], handlerNS, defaultPolicy)
				if tc.operation == "workflow-continue" {
					require.NotEmpty(t, started.GetContinuedExecutionRunId())
				}
			}
		})
	}

	t.Run("use-existing-retains-original-endpoint", func(t *testing.T) {
		blue, err := caller.NewNexusClient(client.NexusClientOptions{Endpoint: endpoints[0], Service: serviceName})
		require.NoError(t, err)
		green, err := caller.NewNexusClient(client.NexusClientOptions{Endpoint: endpoints[1], Service: serviceName})
		require.NoError(t, err)
		id := uuid.NewString()
		opts := client.StartNexusOperationOptions{ID: id, ScheduleToCloseTimeout: 30 * time.Second}
		first, err := blue.ExecuteOperation(ctx, "detached", id, opts)
		require.NoError(t, err)
		var info activity.Info
		select {
		case info = <-pending:
		case <-ctx.Done():
			t.Fatal("timed out waiting for the original activity")
		}
		opts.IDConflictPolicy = enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING
		second, err := green.ExecuteOperation(ctx, "detached", "ignored-input", opts)
		require.NoError(t, err)
		require.Equal(t, first.GetRunID(), second.GetRunID())
		require.NoError(t, handler.CompleteActivityWithOptions(ctx, client.CompleteActivityOptions{
			TaskToken: info.TaskToken, Result: id, NexusSerializationContext: info.NexusSerializationContext,
		}))
		var result string
		require.NoError(t, second.Get(ctx, &result))
		require.Equal(t, id, result)
		polled, err := direct.WorkflowService().PollNexusOperationExecution(ctx, &workflowservice.PollNexusOperationExecutionRequest{
			Namespace: callerNS, OperationId: id, RunId: first.GetRunID(), WaitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		require.NoError(t, err)
		require.Equal(t, endpoints[0], polled.GetPropagatedNexusSerializationContext().GetEndpoint())
		assertSealed(t, polled.GetResult(), handlerNS, bluePolicy)
	})

	t.Run("workflow-caller-mixed-endpoints", func(t *testing.T) {
		w := worker.New(caller, "caller-context", worker.Options{})
		w.RegisterWorkflow(contextCallerWorkflow)
		require.NoError(t, w.Start())
		t.Cleanup(w.Stop)
		run, err := caller.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "caller-context"}, contextCallerWorkflow, endpoints)
		require.NoError(t, err)
		var result []string
		require.NoError(t, run.Get(ctx, &result))
		require.Equal(t, endpoints, result)
		history, err := direct.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: callerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		})
		require.NoError(t, err)
		policies := map[string]config.KeyPolicy{endpoints[0]: bluePolicy, endpoints[1]: greenPolicy}
		byEvent := make(map[int64]string)
		seen := 0
		for _, event := range history.GetHistory().GetEvents() {
			if scheduled := event.GetNexusOperationScheduledEventAttributes(); scheduled != nil {
				byEvent[event.GetEventId()] = scheduled.GetEndpoint()
				assertSealed(t, scheduled.GetInput(), callerNS, policies[scheduled.GetEndpoint()])
			}
			if completed := event.GetNexusOperationCompletedEventAttributes(); completed != nil {
				seen++
				assertSealed(t, completed.GetResult(), handlerNS, policies[byEvent[completed.GetScheduledEventId()]])
			}
		}
		require.Equal(t, 2, seen)
	})
}

func contextBackingWorkflow(ctx workflow.Context, input string) (string, error) {
	if rest, ok := strings.CutPrefix(input, "continue-"); ok {
		return "", workflow.NewContinueAsNewError(ctx, contextBackingWorkflow, rest)
	}
	if strings.HasPrefix(input, "fail-") {
		return "", temporal.NewNonRetryableApplicationError("backing workflow failed", "backing", nil, input)
	}
	return input, nil
}

func contextUpdateWorkflow(ctx workflow.Context) error {
	if err := workflow.SetUpdateHandler(ctx, "echo", func(ctx workflow.Context, input string) (string, error) {
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return input, nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return false })
}

func contextCallerWorkflow(ctx workflow.Context, endpoints []string) ([]string, error) {
	futures := make([]workflow.NexusOperationFuture, len(endpoints))
	for i, endpoint := range endpoints {
		futures[i] = workflow.NewNexusClient(endpoint, "context-service").ExecuteOperation(ctx, "sync", endpoint,
			workflow.NexusOperationOptions{ScheduleToCloseTimeout: 30 * time.Second})
	}
	results := make([]string, len(endpoints))
	for i := range futures {
		if err := futures[i].Get(ctx, &results[i]); err != nil {
			return nil, err
		}
	}
	return results, nil
}
