//go:build integration

package e2e

import (
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/nexuscompletion"
	"go.temporal.io/proxy/pkg/crypto"
)

type externalStartRecovery struct {
	producer, reader, startToken, readToken string
	callerNS, handlerNS, service, operation string
	admin                                   workflowservice.WorkflowServiceClient
	jobs                                    <-chan externalExportJob
	providerCalls                           func(string) int
}

func (f externalStartRecovery) testLostStart(t *testing.T, endpoint string, vault *crypto.Vault, key config.KeyPolicy, forwardStart, completeBeforeAck bool) {
	t.Helper()
	id, requestID := uuid.NewString(), uuid.NewString()
	path := "/operations/" + id
	body, err := json.Marshal(map[string]string{
		"endpoint": endpoint, "service": f.service, "operation": f.operation,
		"input": id, "scheduleToCloseTimeout": "45s",
	})
	require.NoError(t, err)
	killBeforeNexusStartReceipt(t, f.producer, f.startToken, path, requestID, body, forwardStart)

	start := func(requestID string, status int) *workflowservice.StartNexusOperationExecutionResponse {
		t.Helper()
		reply := runNexusRecoveryCaller(t, recoveryCallerRequest{HTTP: &recoveryHTTPCall{
			Method: http.MethodPost, URL: "http://" + f.reader + "/caller" + path, Token: f.readToken, RequestID: requestID, Body: body,
		}})
		require.Equal(t, status, reply.Status, "%s", reply.Body)
		if status != http.StatusCreated {
			return nil
		}
		started := new(workflowservice.StartNexusOperationExecutionResponse)
		require.NoError(t, protojson.Unmarshal(reply.Body, started))
		require.NotEmpty(t, started.GetRunId())
		return started
	}
	describe := func() *workflowservice.DescribeNexusOperationExecutionResponse {
		t.Helper()
		response := readNexusFromFreshCaller(t, f.reader, path+"?includeOutcome=true&noPayloadShorthand", f.readToken, http.StatusOK)
		described := new(workflowservice.DescribeNexusOperationExecutionResponse)
		require.NoError(t, protojson.Unmarshal(response, described))
		require.Equal(t, endpoint, described.GetInfo().GetEndpoint())
		return described
	}
	var runID string
	if forwardStart {
		pending := describe()
		runID = pending.GetRunId()
		require.Empty(t, pending.GetInfo().GetOperationToken(), "worker Start acknowledgement is still blocked")
		require.Nil(t, pending.GetOutcome())
	} else {
		readNexusFromFreshCaller(t, f.reader, path, f.readToken, http.StatusNotFound)
		require.Zero(t, f.providerCalls(id))
		created := start(requestID, http.StatusCreated)
		require.True(t, created.GetStarted())
		runID = created.GetRunId()
	}
	require.NotEmpty(t, runID)

	var job externalExportJob
	select {
	case job = <-f.jobs:
	case <-time.After(10 * time.Second):
		t.Fatal("provider did not receive the original job")
	}
	acknowledge := sync.OnceFunc(func() { close(job.acknowledge) })
	defer acknowledge()
	require.Equal(t, "job-"+id, job.invocation.OperationToken)
	require.Equal(t, f.handlerNS, job.invocation.ProducerNamespace)
	require.Equal(t, endpoint, job.invocation.Endpoint)
	require.Equal(t, 1, f.providerCalls(id))

	poll := func(stage enumspb.NexusOperationWaitStage) *workflowservice.PollNexusOperationExecutionResponse {
		t.Helper()
		response := readNexusFromFreshCaller(t, f.reader, path+"/poll?noPayloadShorthand&waitStage="+stage.String(), f.readToken, http.StatusOK)
		polled := new(workflowservice.PollNexusOperationExecutionResponse)
		require.NoError(t, protojson.Unmarshal(response, polled))
		require.Equal(t, runID, polled.GetRunId())
		require.Equal(t, stage, polled.GetWaitStage())
		require.Equal(t, job.invocation.OperationToken, polled.GetOperationToken())
		serialization := polled.GetPropagatedNexusSerializationContext()
		require.Equal(t, endpoint, serialization.GetEndpoint())
		require.Equal(t, f.service, serialization.GetService())
		require.Equal(t, f.operation, serialization.GetOperation())
		return polled
	}
	if !completeBeforeAck {
		acknowledge()
		require.Nil(t, poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED).GetOutcome())
	}
	assertReplay := func() {
		t.Helper()
		replayed := start(requestID, http.StatusCreated)
		require.Equal(t, runID, replayed.GetRunId())
		require.False(t, replayed.GetStarted())
		require.Equal(t, 1, f.providerCalls(id))
	}
	assertReplay()
	start(uuid.NewString(), http.StatusConflict)
	if completeBeforeAck {
		pending := describe()
		require.Empty(t, pending.GetInfo().GetOperationToken())
		require.Nil(t, pending.GetOutcome())
	}

	ctx := t.Context()
	payload, err := converter.GetDefaultDataConverter().ToPayload("provider outcome " + id)
	require.NoError(t, err)
	prepared, err := nexuscompletion.Prepare(ctx, vault, job.invocation, payload, nil)
	require.NoError(t, err)
	completionClient := &http.Client{Timeout: 10 * time.Second}
	require.NoError(t, prepared.Send(ctx, completionClient))
	stored, err := f.admin.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
		Namespace: f.callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
	})
	require.NoError(t, err)
	require.Equal(t, job.invocation.OperationToken, stored.GetInfo().GetOperationToken())
	assertExternalSeal(t, vault, ctx, stored.GetResult(), f.handlerNS, key, payload)
	require.True(t, proto.Equal(payload, poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED).GetResult()))
	described := describe()
	require.Equal(t, runID, described.GetRunId())
	require.True(t, proto.Equal(payload, described.GetResult()))
	assertReplay()
	acknowledge()
	if completeBeforeAck {
		// Replay again after the held worker is allowed to submit its late reply.
		assertReplay()
	}
	// Count accepted provider requests, including duplicate requests even if the
	// fake provider would derive the same job ID from the same input.
	require.Never(t, func() bool { return f.providerCalls(id) != 1 }, 500*time.Millisecond, 25*time.Millisecond)
	require.Empty(t, f.jobs)
	t.Logf("lost Start response: forwarded=%t completionBeforeWorkerAck=%t providerRequests=%d", forwardStart, completeBeforeAck, f.providerCalls(id))
}
