//go:build integration

package e2e

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

const recoveryCallerEnv = "NEXUS_TEST_RECOVERY_CALLER"

type recoveryHTTPCall struct {
	Method, URL, Token string
	RequestID          string
	Body               json.RawMessage
}

type recoverySDKStart struct {
	Address, Namespace, Endpoint, Service, Operation, ID, Input string
	Callback                                                    client.NexusCompletionCallback
}

type recoverySDKRead struct{ Address, Namespace, ID, RunID string }

type recoveryCallerRequest struct {
	HTTP  *recoveryHTTPCall
	Start *recoverySDKStart
	Read  *recoverySDKRead
	Hold  bool
}

type recoveryCallerReply struct {
	Status         int
	Body           []byte
	RunID, Result  string
	OutcomeContext converter.NexusSerializationContext
}

type recoveryContextConverter struct {
	converter.DataConverter
	observed converter.NexusSerializationContext
}

func (c *recoveryContextConverter) WithSerializationContext(ctx converter.SerializationContext) converter.DataConverter {
	if nexus, ok := ctx.(converter.NexusSerializationContext); ok {
		c.observed = nexus
	}
	return c
}

// TestNexusRecoveryCallerProcess is a subprocess entry point. It performs one
// request and returns its receipt. A starter waits to be killed after that.
func TestNexusRecoveryCallerProcess(t *testing.T) {
	value := os.Getenv(recoveryCallerEnv)
	if value == "" {
		t.Skip("only run as a caller subprocess")
	}
	var input recoveryCallerRequest
	require.NoError(t, json.Unmarshal([]byte(value), &input))
	var reply recoveryCallerReply
	if call := input.HTTP; call != nil {
		req, err := http.NewRequestWithContext(t.Context(), call.Method, call.URL, bytes.NewReader(call.Body))
		require.NoError(t, err)
		if call.Token != "" {
			req.Header.Set("Authorization", "Bearer "+call.Token)
		}
		if call.RequestID != "" {
			req.Header.Set("Request-Id", call.RequestID)
		}
		c := &http.Client{Timeout: 20 * time.Second}
		resp, err := c.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		reply.Status = resp.StatusCode
		reply.Body, err = io.ReadAll(resp.Body)
		require.NoError(t, err)
	} else if start := input.Start; start != nil {
		c, err := client.DialContext(t.Context(), client.Options{HostPort: start.Address, Namespace: start.Namespace})
		require.NoError(t, err)
		defer c.Close()
		nc, err := c.NewNexusClient(client.NexusClientOptions{Endpoint: start.Endpoint, Service: start.Service})
		require.NoError(t, err)
		handle, err := nc.ExecuteOperation(t.Context(), start.Operation, start.Input, client.StartNexusOperationOptions{
			ID: start.ID, CompletionCallbacks: []client.NexusCompletionCallback{start.Callback},
		})
		require.NoError(t, err)
		reply.RunID = handle.GetRunID()
	} else {
		read := input.Read
		require.NotNil(t, read)
		dc := &recoveryContextConverter{DataConverter: converter.GetDefaultDataConverter()}
		c, err := client.DialContext(t.Context(), client.Options{HostPort: read.Address, Namespace: read.Namespace, DataConverter: dc})
		require.NoError(t, err)
		defer c.Close()
		handle := c.GetNexusOperationHandle(client.GetNexusOperationHandleOptions{OperationID: read.ID, RunID: read.RunID})
		require.NoError(t, handle.Get(t.Context(), &reply.Result))
		reply.OutcomeContext = dc.observed
	}
	require.NoError(t, json.NewEncoder(os.Stdout).Encode(reply))
	if input.Hold {
		_, err := io.Copy(io.Discard, os.Stdin)
		require.NoError(t, err)
	}
}

func runNexusRecoveryCaller(t *testing.T, input recoveryCallerRequest) recoveryCallerReply {
	t.Helper()
	cmd, stdout, stdin := startNexusRecoveryCaller(t, input)
	defer stdin.Close()
	var reply recoveryCallerReply
	decodeErr := json.NewDecoder(stdout).Decode(&reply)
	var killErr error
	if decodeErr == nil && input.Hold {
		killErr = cmd.Process.Kill()
	} else {
		stdin.Close()
		_, _ = io.Copy(io.Discard, stdout)
	}
	waitErr := cmd.Wait()
	require.NoError(t, killErr)
	require.NoError(t, decodeErr, "caller process error: %v\n%s", waitErr, cmd.Stderr)
	if input.Hold {
		requireKilledCaller(t, waitErr)
	} else {
		require.NoError(t, waitErr, "%s", cmd.Stderr)
	}
	return reply
}

func startNexusRecoveryCaller(t *testing.T, input recoveryCallerRequest) (*exec.Cmd, io.ReadCloser, io.WriteCloser) {
	t.Helper()
	data, err := json.Marshal(input)
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestNexusRecoveryCallerProcess$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), recoveryCallerEnv+"="+string(data))
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	cmd.Stderr = new(bytes.Buffer)
	require.NoError(t, cmd.Start())
	return cmd, stdout, stdin
}

func requireKilledCaller(t *testing.T, waitErr error) {
	t.Helper()
	var exited *exec.ExitError
	require.ErrorAs(t, waitErr, &exited)
	require.Equal(t, -1, exited.ExitCode(), "starter must be killed")
}

func readNexusFromFreshCaller(t *testing.T, address, path, token string, status int) []byte {
	t.Helper()
	reply := runNexusRecoveryCaller(t, recoveryCallerRequest{HTTP: &recoveryHTTPCall{
		Method: http.MethodGet, URL: "http://" + address + "/caller" + path, Token: token,
	}})
	require.Equal(t, status, reply.Status, "%s: %s", path, reply.Body)
	return reply.Body
}
