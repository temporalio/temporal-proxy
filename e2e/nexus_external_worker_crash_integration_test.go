//go:build integration

package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/nexuscompletion"
	"go.temporal.io/proxy/pkg/crypto"
)

const externalWorkerEnv = "NEXUS_EXTERNAL_TEST_WORKER"

type externalWorkerConfig struct {
	Address, Namespace, Queue, Service, Operation, Provider, CompletionURL string
}

// TestNexusExternalWorkerProcess runs a real worker in a separate process. It
// reports provider acceptance before the test permits the Start reply.
func TestNexusExternalWorkerProcess(t *testing.T) {
	value := os.Getenv(externalWorkerEnv)
	if value == "" {
		t.Skip("only run as an external worker subprocess")
	}
	var cfg externalWorkerConfig
	require.NoError(t, json.Unmarshal([]byte(value), &cfg))
	c, err := client.DialContext(t.Context(), client.Options{
		HostPort: cfg.Address, Namespace: cfg.Namespace,
		Logger: log.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, nil))),
	})
	require.NoError(t, err)
	defer c.Close()
	jobs := make(chan externalExportJob, 1)
	service := nexus.NewService(cfg.Service)
	require.NoError(t, service.Register(&externalExportOperation{
		operation: cfg.Operation, provider: cfg.Provider, completionURL: cfg.CompletionURL, startedJobs: jobs,
	}))
	source := worker.New(c, cfg.Queue, worker.Options{})
	source.RegisterNexusService(service)
	require.NoError(t, source.Start())
	defer source.Stop()
	select {
	case job := <-jobs:
		require.NoError(t, json.NewEncoder(os.Stdout).Encode(job.invocation))
		var release [1]byte
		_, err := io.ReadFull(os.Stdin, release[:])
		require.NoError(t, err)
		close(job.acknowledge)
		_, err = io.Copy(io.Discard, os.Stdin)
		require.NoError(t, err)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
}

type externalWorkerProcess struct {
	input  io.WriteCloser
	output *json.Decoder
	stop   func() (error, error)
}

func startExternalWorkerProcess(t *testing.T, cfg externalWorkerConfig) externalWorkerProcess {
	t.Helper()
	data, err := json.Marshal(cfg)
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestNexusExternalWorkerProcess$", "-test.timeout=40s")
	cmd.Env = append(os.Environ(), externalWorkerEnv+"="+string(data))
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	stop := sync.OnceValues(func() (error, error) {
		killErr := cmd.Process.Kill()
		_ = stdin.Close()
		return killErr, cmd.Wait()
	})
	t.Cleanup(func() { _, _ = stop() })
	return externalWorkerProcess{input: stdin, output: json.NewDecoder(stdout), stop: stop}
}

// The provider survives both worker processes. Every accepted new job gets a
// unique ID, and every submission is recorded even when the key is reused.
func newExternalCrashProvider(t *testing.T, deduplicate bool) (string, func() ([]string, int)) {
	t.Helper()
	var mu sync.Mutex
	var requests []string
	var created int
	jobs := make(map[string]string)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input string
		requestID := r.Header.Get("Idempotency-Key")
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&input) != nil || input == "" || requestID == "" {
			http.Error(w, "invalid job", http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests = append(requests, requestID)
		job := jobs[requestID]
		if !deduplicate || job == "" {
			created++
			job = fmt.Sprintf("job-%d-%s", created, input)
			jobs[requestID] = job
		}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(job)
	}))
	t.Cleanup(provider.Close)
	return provider.URL, func() ([]string, int) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(requests), created
	}
}

func (f externalStartRecovery) testWorkerCrash(t *testing.T, endpoint string, vault *crypto.Vault, key config.KeyPolicy, cfg externalWorkerConfig, replacementAddress string, deduplicate bool) {
	t.Helper()
	provider, submissions := newExternalCrashProvider(t, deduplicate)
	cfg.Provider = provider
	firstWorker := startExternalWorkerProcess(t, cfg)
	id, callerRequestID := uuid.NewString(), uuid.NewString()
	path := "/operations/" + id
	body, err := json.Marshal(map[string]string{
		"endpoint": endpoint, "service": f.service, "operation": f.operation,
		"input": id, "scheduleToCloseTimeout": "50s",
	})
	require.NoError(t, err)
	receipt := runNexusRecoveryCaller(t, recoveryCallerRequest{HTTP: &recoveryHTTPCall{
		Method: http.MethodPost, URL: "http://" + f.producer + "/caller" + path,
		Token: f.startToken, RequestID: callerRequestID, Body: body,
	}})
	require.Equal(t, http.StatusCreated, receipt.Status, "%s", receipt.Body)
	started := new(workflowservice.StartNexusOperationExecutionResponse)
	require.NoError(t, protojson.Unmarshal(receipt.Body, started))
	require.True(t, started.GetStarted())
	runID := started.GetRunId()
	require.NotEmpty(t, runID)

	describe := func() *workflowservice.DescribeNexusOperationExecutionResponse {
		t.Helper()
		described := new(workflowservice.DescribeNexusOperationExecutionResponse)
		response := readNexusFromFreshCaller(t, f.reader, path+"?includeOutcome=true&noPayloadShorthand", f.readToken, http.StatusOK)
		require.NoError(t, protojson.Unmarshal(response, described))
		require.Equal(t, runID, described.GetRunId())
		return described
	}
	var original nexuscompletion.Invocation
	require.NoError(t, firstWorker.output.Decode(&original))
	require.Equal(t, f.handlerNS, original.ProducerNamespace)
	require.Equal(t, endpoint, original.Endpoint)
	pending := describe()
	handlerRequestID := pending.GetInfo().GetRequestId()
	require.NotEmpty(t, handlerRequestID)
	require.NotEqual(t, callerRequestID, handlerRequestID)
	require.Empty(t, pending.GetInfo().GetOperationToken())
	require.Nil(t, pending.GetOutcome())
	requests, created := submissions()
	require.Equal(t, []string{handlerRequestID}, requests)
	require.Equal(t, 1, created)
	killErr, waitErr := firstWorker.stop()
	require.NoError(t, killErr)
	requireKilledCaller(t, waitErr)

	// No caller reissues Start. Only Server's retry can reach this worker.
	cfg.Address = replacementAddress
	retryWorker := startExternalWorkerProcess(t, cfg)
	var retried nexuscompletion.Invocation
	require.NoError(t, retryWorker.output.Decode(&retried))
	require.Equal(t, f.handlerNS, retried.ProducerNamespace)
	require.Equal(t, endpoint, retried.Endpoint)
	requests, created = submissions()
	require.Equal(t, []string{handlerRequestID, handlerRequestID}, requests)
	if deduplicate {
		require.Equal(t, 1, created)
		require.Equal(t, original.OperationToken, retried.OperationToken)
	} else {
		require.Equal(t, 2, created)
		require.NotEqual(t, original.OperationToken, retried.OperationToken)
	}
	_, err = retryWorker.input.Write([]byte{1})
	require.NoError(t, err)
	poll := func(stage enumspb.NexusOperationWaitStage) *workflowservice.PollNexusOperationExecutionResponse {
		t.Helper()
		polled := new(workflowservice.PollNexusOperationExecutionResponse)
		response := readNexusFromFreshCaller(t, f.reader, path+"/poll?noPayloadShorthand&waitStage="+stage.String(), f.readToken, http.StatusOK)
		require.NoError(t, protojson.Unmarshal(response, polled))
		require.Equal(t, runID, polled.GetRunId())
		require.Equal(t, stage, polled.GetWaitStage())
		require.Equal(t, retried.OperationToken, polled.GetOperationToken())
		return polled
	}
	require.Nil(t, poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED).GetOutcome())

	ctx := t.Context()
	completionClient := &http.Client{Timeout: 10 * time.Second}
	prepare := func(invocation nexuscompletion.Invocation) (*nexuscompletion.Prepared, *commonpb.Payload) {
		t.Helper()
		payload, err := converter.GetDefaultDataConverter().ToPayload("outcome for " + invocation.OperationToken)
		require.NoError(t, err)
		prepared, err := nexuscompletion.Prepare(ctx, vault, invocation, payload, nil)
		require.NoError(t, err)
		return prepared, payload
	}
	var completion *nexuscompletion.Prepared
	var payload *commonpb.Payload
	if deduplicate {
		// The replacement can attach a usable invocation to the original job.
		completion, payload = prepare(retried)
	} else {
		// Model a completion adapter that retained the original invocation
		// independently of the crashed worker. Send that job's result first.
		completion, payload = prepare(original)
	}
	require.NoError(t, completion.Send(ctx, completionClient))
	if !deduplicate {
		duplicate, _ := prepare(retried)
		var rejected *nexuscompletion.HTTPStatusError
		require.ErrorAs(t, duplicate.Send(ctx, completionClient), &rejected)
		require.Equal(t, http.StatusBadRequest, rejected.StatusCode)
	}
	stored, err := f.admin.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
		Namespace: f.callerNS, OperationId: id, RunId: runID, IncludeOutcome: true,
	})
	require.NoError(t, err)
	assertExternalSeal(t, vault, ctx, stored.GetResult(), f.handlerNS, key, payload)
	require.True(t, proto.Equal(payload, describe().GetResult()))
	closed := poll(enumspb.NEXUS_OPERATION_WAIT_STAGE_CLOSED)
	require.True(t, proto.Equal(payload, closed.GetResult()))
	require.Equal(t, endpoint, closed.GetPropagatedNexusSerializationContext().GetEndpoint())
	finalRequests, finalCreated := submissions()
	require.Equal(t, requests, finalRequests)
	require.Equal(t, created, finalCreated)
	t.Logf("worker killed before Start acknowledgement: providerAttempts=%d jobsCreated=%d firstJob=%q retryJob=%q", len(requests), created, original.OperationToken, retried.OperationToken)
}
