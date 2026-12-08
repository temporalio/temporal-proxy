//go:build integration

package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
)

func testNexusStartResponseLoss(t *testing.T, producer, reader, startToken, readToken, endpoint, service string, handler client.Client, forwardStart bool) {
	t.Helper()
	id, requestID := uuid.NewString(), uuid.NewString()
	path := "/operations/" + id
	startBody := func(input string) json.RawMessage {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"endpoint": endpoint, "service": service, "operation": "workflow",
			"input": mountedHTTPInput{Value: input}, "scheduleToCloseTimeout": "45s",
		})
		require.NoError(t, err)
		return body
	}
	body := startBody(id)
	killBeforeNexusStartReceipt(t, producer, startToken, path, requestID, body, forwardStart)

	start := func(body json.RawMessage, requestID string, status int) *workflowservice.StartNexusOperationExecutionResponse {
		t.Helper()
		reply := runNexusRecoveryCaller(t, recoveryCallerRequest{HTTP: &recoveryHTTPCall{
			Method: http.MethodPost, URL: "http://" + reader + "/caller" + path, Token: readToken, RequestID: requestID, Body: body,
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
	describe := func(status int) *workflowservice.DescribeNexusOperationExecutionResponse {
		t.Helper()
		// Supply the operation ID in the route only. The reader has no receipt or Start parameters.
		body := readNexusFromFreshCaller(t, reader, path, readToken, status)
		if status != http.StatusOK {
			return nil
		}
		described := new(workflowservice.DescribeNexusOperationExecutionResponse)
		require.NoError(t, protojson.Unmarshal(body, described))
		require.Equal(t, endpoint, described.GetInfo().GetEndpoint())
		return described
	}
	poll := func(waitStage enumspb.NexusOperationWaitStage, runID string) *workflowservice.PollNexusOperationExecutionResponse {
		t.Helper()
		body := readNexusFromFreshCaller(t, reader, path+"/poll?noPayloadShorthand&waitStage="+waitStage.String(), readToken, http.StatusOK)
		polled := new(workflowservice.PollNexusOperationExecutionResponse)
		require.NoError(t, protojson.Unmarshal(body, polled))
		require.Equal(t, runID, polled.GetRunId())
		require.Equal(t, waitStage, polled.GetWaitStage())
		require.Equal(t, endpoint, polled.GetPropagatedNexusSerializationContext().GetEndpoint())
		return polled
	}

	var runID string
	if forwardStart {
		described := describe(http.StatusOK)
		runID = described.GetRunId()
		require.NotEmpty(t, runID)
		require.Nil(t, described.GetOutcome())
	} else {
		describe(http.StatusNotFound)
		created := start(body, requestID, http.StatusCreated)
		require.True(t, created.GetStarted())
		runID = created.GetRunId()
	}

	started := poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, runID)
	require.NotEmpty(t, started.GetOperationToken())
	require.Nil(t, started.GetOutcome())
	assertSameRun := func() {
		t.Helper()
		replayed := start(body, requestID, http.StatusCreated)
		require.Equal(t, runID, replayed.GetRunId())
		require.False(t, replayed.GetStarted(), "a replay must reuse the existing run")
	}
	assertSameRun()
	start(body, uuid.NewString(), http.StatusConflict)
	finish := func(input, runID string) {
		t.Helper()
		require.NoError(t, handler.SignalWorkflow(t.Context(), input, "", "release", false))
		closed := poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED, runID)
		var result string
		require.NoError(t, converter.GetDefaultDataConverter().FromPayload(closed.GetResult(), &result))
		require.Equal(t, input, result)
	}
	finish(id, runID)
	assertSameRun()

	if forwardStart {
		// A new Request-Id is a different Start under the default reuse policy.
		// An operation-ID-only read now targets the newer run.
		newInput := "next-" + id
		newRun := start(startBody(newInput), uuid.NewString(), http.StatusCreated)
		require.True(t, newRun.GetStarted())
		require.NotEqual(t, runID, newRun.GetRunId())
		poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED, newRun.GetRunId())
		require.Equal(t, newRun.GetRunId(), describe(http.StatusOK).GetRunId())
		start(body, requestID, http.StatusConflict)
		finish(newInput, newRun.GetRunId())
	}
	t.Logf("caller killed before receiving Start response (forwarded=%t); operation-ID-only reads and same-Request-Id retries verified", forwardStart)
}

// The relay never writes response headers to the caller. In the committed case
// it first waits for the real mounted handler to acknowledge the Start.
func killBeforeNexusStartReceipt(t *testing.T, producer, token, path, requestID string, body json.RawMessage, forward bool) {
	t.Helper()
	type admission struct {
		status int
		err    error
	}
	ready := make(chan admission, 1)
	relay := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if !forward {
			ready <- admission{}
		} else {
			upstream, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+producer+r.URL.RequestURI(), r.Body)
			if err != nil {
				ready <- admission{err: err}
				return
			}
			upstream.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(upstream)
			if err != nil {
				ready <- admission{err: err}
				return
			}
			defer resp.Body.Close()
			_, err = io.Copy(io.Discard, resp.Body)
			ready <- admission{status: resp.StatusCode, err: err}
		}
		select {
		case <-r.Context().Done():
		case <-t.Context().Done():
		}
	}))
	t.Cleanup(relay.Close)
	cmd, stdout, stdin := startNexusRecoveryCaller(t, recoveryCallerRequest{HTTP: &recoveryHTTPCall{
		Method: http.MethodPost, URL: relay.URL + "/caller" + path, Token: token, RequestID: requestID, Body: body,
	}})
	defer stdin.Close()
	var observed admission
	var arrived bool
	select {
	case observed = <-ready:
		arrived = true
	case <-time.After(10 * time.Second):
	}
	killErr := cmd.Process.Kill()
	receipt, readErr := io.ReadAll(stdout)
	waitErr := cmd.Wait()
	require.True(t, arrived, "relay never received Start")
	require.NoError(t, observed.err)
	if forward {
		require.Equal(t, http.StatusCreated, observed.status, "withheld response must acknowledge committed Start")
	}
	require.NoError(t, killErr)
	require.NoError(t, readErr)
	requireKilledCaller(t, waitErr)
	require.Empty(t, receipt, "caller must have died before receiving a response")
}
