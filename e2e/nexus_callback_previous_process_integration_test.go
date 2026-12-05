//go:build integration

package e2e

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/proxy/internal/config"
)

func startPreviousCallbackProxy(t *testing.T, upstream, endpoint string, defaultKey, endpointKey config.KeyPolicy, strict bool) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	path := filepath.Join(t.TempDir(), "proxy.yaml")
	configYAML := fmt.Sprintf(`hostPort: %q
insecure: true
metrics:
  hostPort: "127.0.0.1:0"
routing:
  default: local
upstreams:
  - name: local
    hostPort: %q
    insecure: true
`, address, upstream)
	if strict {
		configYAML += fmt.Sprintf(`encryption:
  enabled: true
  failures: true
  namespaceBinding: strict
  default:
    uri: %q
    duration: 1h
  nexusEndpoints:
    %q:
      uri: %q
      duration: 1h
`, defaultKey.URI.String(), endpoint, endpointKey.URI.String())
	}
	require.NoError(t, os.WriteFile(path, []byte(configYAML), 0600))
	readOutput := startCallbackProcess(t, os.Getenv("NEXUS_CONTEXT_PREVIOUS_PROXY_BIN"), nil, "serve", "--config", path)
	ready := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	require.True(t, ready, "previous proxy failed to listen: %s", readOutput())
	return address
}

func startCallbackProcess(t *testing.T, binary string, env []string, args ...string) func() string {
	t.Helper()
	out, err := os.Create(filepath.Join(t.TempDir(), "process.log"))
	require.NoError(t, err)
	t.Cleanup(func() { out.Close() })
	cmd := exec.Command(binary, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = out, out
	require.NoError(t, cmd.Start())
	readOutput := func() string {
		data, err := os.ReadFile(out.Name())
		require.NoError(t, err)
		return string(data)
	}
	t.Cleanup(func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Log(readOutput())
		}
	})
	return readOutput
}
