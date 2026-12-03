package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDecodeShippedConfigs keeps the dev and example configs free of unknown
// keys. It decodes without preparing, since preparing reads TLS files that are
// generated locally and absent in CI.
func TestDecodeShippedConfigs(t *testing.T) {
	t.Parallel()

	examples, err := filepath.Glob("../../examples/*/config.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, examples)

	for _, path := range append(examples, "../../dev/config.yaml") {
		t.Run(path, func(t *testing.T) {
			t.Parallel()

			data, err := os.ReadFile(path)
			require.NoError(t, err)

			_, err = decode(data)
			require.NoError(t, err)
		})
	}
}
