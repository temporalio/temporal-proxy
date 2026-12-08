//go:build integration

package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/pkg/codec"
)

func testDirectWorkflowEnvelopeHandler(t *testing.T, route protectedNexusRoute) {
	const operation = "direct-workflow"
	call := route.mount(t)
	handler := route.dialDirectHandler(t, true)
	service := nexus.NewService(protectedService)
	require.NoError(t, service.Register(temporalnexus.NewWorkflowRunOperation(operation, directEnvelopeWorkflow,
		func(_ context.Context, id string, _ nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: id}, nil
		})))
	receiver := worker.New(handler, route.endpoint, worker.Options{})
	receiver.RegisterNexusService(service)
	receiver.RegisterWorkflow(directEnvelopeWorkflow)
	require.NoError(t, receiver.Start())
	t.Cleanup(receiver.Stop)

	for _, scenario := range []struct {
		name   string
		status enumspb.NexusOperationExecutionStatus
	}{
		{"success", enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED},
		{"failure", enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED},
		{"cancellation", enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			id := uuid.NewString()
			runID := route.start(t, call, id, operation)
			path, query := "/operations/"+id, "?noPayloadShorthand&runId="+runID
			pending := new(workflowservice.PollNexusOperationExecutionResponse)
			data := call(t, http.MethodGet, path+"/poll"+query+"&waitStage=NEXUS_OPERATION_WAIT_STAGE_STARTED", nil, http.StatusOK)
			require.NoError(t, protojson.Unmarshal(data, pending))
			require.Equal(t, enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, pending.GetWaitStage())
			require.NotEmpty(t, pending.GetOperationToken())
			require.Nil(t, pending.GetOutcome())

			if scenario.status == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED {
				call(t, http.MethodPost, path+"/cancel"+query, nil, http.StatusAccepted)
			} else {
				require.NoError(t, handler.SignalWorkflow(t.Context(), id, "", "release", scenario.status == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED))
			}
			pollPath := path + "/poll" + query + "&waitStage=NEXUS_OPERATION_WAIT_STAGE_CLOSED"
			polled := new(workflowservice.PollNexusOperationExecutionResponse)
			if scenario.status == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED {
				data = call(t, http.MethodGet, pollPath, nil, http.StatusOK)
				require.NoError(t, protojson.Unmarshal(data, polled))
				require.Equal(t, enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED, polled.GetWaitStage())
				require.Equal(t, route.endpoint, polled.GetPropagatedNexusSerializationContext().GetEndpoint())
			} else {
				data = call(t, http.MethodGet, pollPath, nil, http.StatusFailedDependency)
				assertHTTPNexusFailureDetail(t, data, id)
				require.NotContains(t, string(data), codec.EncodedFailureMessage)
			}
			described := new(workflowservice.DescribeNexusOperationExecutionResponse)
			data = call(t, http.MethodGet, path+query+"&includeOutcome=true", nil, http.StatusOK)
			require.NoError(t, protojson.Unmarshal(data, described))
			require.Equal(t, scenario.status, described.GetInfo().GetStatus())
			stored := route.rawOperation(t, id, runID)
			workflowHistory, err := route.admin.GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: route.handlerNS, Execution: &commonpb.WorkflowExecution{WorkflowId: id},
			})
			require.NoError(t, err)
			require.Empty(t, workflowHistory.GetNextPageToken(), "the short test Workflow must fit on one history page")
			events := workflowHistory.GetHistory().GetEvents()
			require.GreaterOrEqual(t, len(events), 2)
			started := events[0].GetWorkflowExecutionStartedEventAttributes()
			source := started.GetPropagatedNexusSerializationContext()
			require.Equal(t, route.endpoint, source.GetEndpoint())
			require.Equal(t, protectedService, source.GetService())
			require.Equal(t, operation, source.GetOperation())
			require.Len(t, started.GetInput().GetPayloads(), 1)
			requireSealedBy(t, started.GetInput().GetPayloads()[0], route.handlerNS, route.handlerKey)
			if scenario.status != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED {
				var signals int
				for _, event := range events {
					if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
						signals++
						require.Equal(t, "release", signal.GetSignalName())
						require.Len(t, signal.GetInput().GetPayloads(), 1)
						requireSealedBy(t, signal.GetInput().GetPayloads()[0], route.handlerNS, route.handlerKey)
					}
				}
				require.Equal(t, 1, signals)
			}
			closed := events[len(events)-1]

			switch scenario.status {
			case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED:
				var value string
				require.NoError(t, converter.GetDefaultDataConverter().FromPayload(polled.GetResult(), &value))
				require.Equal(t, "workflow opened "+id, value)
				require.True(t, proto.Equal(polled.GetResult(), described.GetResult()))
				requireSealedBy(t, stored.GetResult(), route.handlerNS, route.endpointKey)
				workflowResult := closed.GetWorkflowExecutionCompletedEventAttributes().GetResult().GetPayloads()
				require.Len(t, workflowResult, 1)
				require.True(t, proto.Equal(workflowResult[0], stored.GetResult()))
			case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED:
				requirePlainNexusDetail(t, described.GetFailure(), id)
				failure := closed.GetWorkflowExecutionFailedEventAttributes().GetFailure()
				requireSealedBy(t, failure.GetEncodedAttributes(), route.handlerNS, route.endpointKey)
				details := getLaunchFailureDetails(stored.GetFailure())
				require.Len(t, details.GetPayloads(), 1)
				requireSealedBy(t, details.GetPayloads()[0], route.handlerNS, route.endpointKey)
				require.True(t, proto.Equal(getLaunchFailureDetails(failure), details))
				var preservedAttributes bool
				for cause := stored.GetFailure(); cause != nil; cause = cause.GetCause() {
					if proto.Equal(cause.GetEncodedAttributes(), failure.GetEncodedAttributes()) {
						preservedAttributes = true
						break
					}
				}
				require.True(t, preservedAttributes, "Server must preserve the sealed failure attributes")
			case enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED:
				requirePlainNexusDetail(t, described.GetFailure(), id)
				details := getLaunchFailureDetails(stored.GetFailure())
				require.Len(t, details.GetPayloads(), 1)
				requireSealedBy(t, details.GetPayloads()[0], route.handlerNS, route.endpointKey)
				require.True(t, proto.Equal(closed.GetWorkflowExecutionCanceledEventAttributes().GetDetails(), details))
			}
			t.Log("direct SDK Workflow used the handler Namespace key for input and the endpoint key for the terminal payload")
		})
	}
}

func directEnvelopeWorkflow(ctx workflow.Context, input string) (string, error) {
	var fail bool
	selector := workflow.NewSelector(ctx)
	selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	selector.AddReceive(workflow.GetSignalChannel(ctx, "release"), func(channel workflow.ReceiveChannel, _ bool) {
		channel.Receive(ctx, &fail)
	})
	selector.Select(ctx)
	if ctx.Err() != nil {
		return "", temporal.NewCanceledError(input)
	}
	if fail {
		return "", temporal.NewNonRetryableApplicationError("direct backing Workflow failure", "direct-workflow", nil, input)
	}
	return "workflow opened " + input, nil
}
