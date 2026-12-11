package crypto_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azkeys"
	"github.com/stretchr/testify/require"

	"go.temporal.io/proxy/pkg/crypto"
)

const azureTestURI = "azurekeyvault+versioned://v.vault.azure.net/keys/k"

type (
	// fakeAzure stands in for Key Vault. Encrypt uses the current version and
	// reports it in the KID; Decrypt only reverses ciphertext made by the version
	// it is asked for, so a wrong version fails the round trip.
	fakeAzure struct {
		mu       sync.Mutex
		current  string
		kid      func(name, version string) *azkeys.ID
		noResult bool
		decErr   error
		encCalls []azureCall
		decCalls []azureCall
	}

	azureCall struct {
		name, version string
		alg           azkeys.EncryptionAlgorithm
	}
)

func TestAzureVersionedKey_RoundTripAcrossRotation(t *testing.T) {
	t.Parallel()

	fake := &fakeAzure{current: "v1"}
	k := openAzureKey(t, azureTestURI, fake)

	a, err := k.Encrypt(t.Context(), "ns", []byte("dek-a"))
	require.NoError(t, err)

	fake.rotate("v2")

	b, err := k.Encrypt(t.Context(), "ns", []byte("dek-b"))
	require.NoError(t, err)

	gotA, err := k.Decrypt(t.Context(), a)
	require.NoError(t, err)
	require.Equal(t, []byte("dek-a"), gotA)

	gotB, err := k.Decrypt(t.Context(), b)
	require.NoError(t, err)
	require.Equal(t, []byte("dek-b"), gotB)

	enc, dec := fake.calls()
	require.Equal(t, []string{"", ""}, versionsOf(enc), "wraps always ask for the latest version")
	require.Equal(t, []string{"v1", "v2"}, versionsOf(dec), "unwraps ask for the version that wrapped")
}

func TestAzureVersionedKey_WrappedLayout(t *testing.T) {
	t.Parallel()

	k := openAzureKey(t, azureTestURI, &fakeAzure{current: "v1"})

	ct, err := k.Encrypt(t.Context(), "ns", []byte("dek"))
	require.NoError(t, err)

	require.True(t, bytes.HasPrefix(ct, []byte{0x01, 0x02, 'v', '1'}), "got % x", ct)
	require.Greater(t, len(ct), 4, "the RSA ciphertext follows the version")
}

func TestNewAzureVersionedKey_URI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		uri       string
		wantName  string
		wantAlg   azkeys.EncryptionAlgorithm
		wantErrIn string
	}{
		{name: "unversioned", uri: azureTestURI, wantName: "k", wantAlg: azkeys.EncryptionAlgorithmRSAOAEP256},
		{name: "trailing slash", uri: azureTestURI + "/", wantName: "k", wantAlg: azkeys.EncryptionAlgorithmRSAOAEP256},
		{
			name:     "upper case scheme",
			uri:      "AZUREKEYVAULT+VERSIONED://v.vault.azure.net/keys/k",
			wantName: "k",
			wantAlg:  azkeys.EncryptionAlgorithmRSAOAEP256,
		},
		{
			name:     "algorithm",
			uri:      azureTestURI + "?algorithm=RSA-OAEP",
			wantName: "k",
			wantAlg:  azkeys.EncryptionAlgorithmRSAOAEP,
		},
		{name: "pinned version", uri: azureTestURI + "/abc123", wantErrIn: "must not pin a key version"},
		{name: "symmetric algorithm", uri: azureTestURI + "?algorithm=A256GCM", wantErrIn: "algorithm"},
		{name: "rsa1_5 algorithm", uri: azureTestURI + "?algorithm=RSA1_5", wantErrIn: "algorithm"},
		{name: "unknown algorithm", uri: azureTestURI + "?algorithm=bogus", wantErrIn: "algorithm"},
		{name: "no host", uri: "azurekeyvault+versioned:///keys/k", wantErrIn: "vault"},
		{name: "not a key", uri: "azurekeyvault+versioned://v.vault.azure.net/secrets/k", wantErrIn: "/keys/"},
		{name: "no key name", uri: "azurekeyvault+versioned://v.vault.azure.net/keys/", wantErrIn: "/keys/"},
		{name: "unknown query", uri: azureTestURI + "?foo=bar", wantErrIn: "foo"},
		{name: "wrong scheme", uri: "azurekeyvault://v.vault.azure.net/keys/k", wantErrIn: "scheme"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeAzure{current: "v1"}
			var vaultURL string
			k, err := crypto.NewAzureVersionedKeyWithClient(tt.uri, func(u string) (crypto.AzureKeyClient, error) {
				vaultURL = u
				return fake, nil
			})

			if tt.wantErrIn != "" {
				require.ErrorContains(t, err, tt.wantErrIn)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.uri, k.ID(), "the ID is the URI exactly as configured")
			require.Equal(t, "https://v.vault.azure.net/", vaultURL)

			_, err = k.Encrypt(t.Context(), "ns", []byte("dek"))
			require.NoError(t, err)

			enc, _ := fake.calls()
			require.Equal(t, tt.wantName, enc[0].name)
			require.Equal(t, tt.wantAlg, enc[0].alg)
		})
	}
}

func TestNewAzureVersionedKey_ClientErrorReachesTheCaller(t *testing.T) {
	t.Parallel()

	boom := errors.New("no credentials")
	_, err := crypto.NewAzureVersionedKeyWithClient(azureTestURI, func(string) (crypto.AzureKeyClient, error) {
		return nil, boom
	})
	require.ErrorIs(t, err, boom)
}

func TestAzureVersionedKey_EncryptRequiresVersion(t *testing.T) {
	t.Parallel()

	tests := map[string]func(name, version string) *azkeys.ID{
		"nil kid": func(string, string) *azkeys.ID { return nil },
		"unversioned kid": func(name, _ string) *azkeys.ID {
			id := azkeys.ID("https://v.vault.azure.net/keys/" + name)
			return &id
		},
	}

	for name, kid := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			k := openAzureKey(t, azureTestURI, &fakeAzure{current: "v1", kid: kid})

			ct, err := k.Encrypt(t.Context(), "ns", []byte("dek"))
			require.ErrorContains(t, err, "version")
			require.Nil(t, ct)
		})
	}
}

func TestAzureVersionedKey_EncryptRequiresCiphertext(t *testing.T) {
	t.Parallel()

	k := openAzureKey(t, azureTestURI, &fakeAzure{current: "v1", noResult: true})

	ct, err := k.Encrypt(t.Context(), "ns", []byte("dek"))
	require.ErrorContains(t, err, "ciphertext")
	require.Nil(t, ct)
}

func TestAzureVersionedKey_DecryptRejectsMalformed(t *testing.T) {
	t.Parallel()

	withLen := func(n uint64, rest ...byte) []byte {
		return append(binary.AppendUvarint([]byte{0x01}, n), rest...)
	}

	tests := map[string][]byte{
		"empty":              {},
		"zero format":        {0x00, 0x02, 'v', '1', 0xff},
		"future format":      {0x02, 0x02, 'v', '1', 0xff},
		"truncated uvarint":  {0x01, 0x80},
		"empty version":      withLen(0, 0xff),
		"oversized version":  withLen(300, bytes.Repeat([]byte{'a'}, 301)...),
		"version past end":   withLen(5, 'v', '1'),
		"no ciphertext left": withLen(2, 'v', '1'),
		"non-minimal length": {0x01, 0x82, 0x00, 'v', '1', 0xff},
	}

	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeAzure{current: "v1"}
			k := openAzureKey(t, azureTestURI, fake)

			pt, err := k.Decrypt(t.Context(), in)
			require.Error(t, err)
			require.Nil(t, pt)

			_, dec := fake.calls()
			require.Empty(t, dec, "malformed input must not reach Azure")
		})
	}
}

func TestAzureVersionedKey_DecryptWrapsAzureErrors(t *testing.T) {
	t.Parallel()

	boom := errors.New("key version disabled")
	fake := &fakeAzure{current: "v1"}
	k := openAzureKey(t, azureTestURI, fake)

	ct, err := k.Encrypt(t.Context(), "ns", []byte("dek"))
	require.NoError(t, err)

	fake.failDecrypt(boom)

	_, err = k.Decrypt(t.Context(), ct)
	require.ErrorIs(t, err, boom)
}

func TestAzureVersionedKey_EncryptIgnoresNamespace(t *testing.T) {
	t.Parallel()

	fake := &fakeAzure{current: "v1"}
	k := openAzureKey(t, azureTestURI, fake)

	for _, ns := range []string{"a", "b"} {
		_, err := k.Encrypt(t.Context(), ns, []byte("dek"))
		require.NoError(t, err)
	}

	enc, _ := fake.calls()
	require.Equal(t, enc[0], enc[1])
}

func (f *fakeAzure) Encrypt(
	_ context.Context,
	name, version string,
	p azkeys.KeyOperationParameters,
	_ *azkeys.EncryptOptions,
) (azkeys.EncryptResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.encCalls = append(f.encCalls, azureCall{name: name, version: version, alg: *p.Algorithm})

	used := version
	if used == "" {
		used = f.current
	}

	kid := f.kid
	if kid == nil {
		kid = func(name, version string) *azkeys.ID {
			id := azkeys.ID(fmt.Sprintf("https://v.vault.azure.net/keys/%s/%s", name, version))
			return &id
		}
	}

	var result []byte
	if !f.noResult {
		result = append([]byte(used+"|"), p.Value...)
	}

	return azkeys.EncryptResponse{KeyOperationResult: azkeys.KeyOperationResult{
		KID:    kid(name, used),
		Result: result,
	}}, nil
}

func (f *fakeAzure) Decrypt(
	_ context.Context,
	name, version string,
	p azkeys.KeyOperationParameters,
	_ *azkeys.DecryptOptions,
) (azkeys.DecryptResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.decCalls = append(f.decCalls, azureCall{name: name, version: version, alg: *p.Algorithm})
	if f.decErr != nil {
		return azkeys.DecryptResponse{}, f.decErr
	}

	pt, ok := bytes.CutPrefix(p.Value, []byte(version+"|"))
	if !ok {
		return azkeys.DecryptResponse{}, fmt.Errorf("ciphertext was not made by version %q", version)
	}

	return azkeys.DecryptResponse{KeyOperationResult: azkeys.KeyOperationResult{Result: pt}}, nil
}

func (f *fakeAzure) rotate(version string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.current = version
}

func (f *fakeAzure) failDecrypt(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.decErr = err
}

func (f *fakeAzure) calls() (enc, dec []azureCall) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]azureCall(nil), f.encCalls...), append([]azureCall(nil), f.decCalls...)
}

func openAzureKey(t *testing.T, uri string, fake *fakeAzure) *crypto.AzureVersionedKey {
	t.Helper()

	k, err := crypto.NewAzureVersionedKeyWithClient(uri, func(string) (crypto.AzureKeyClient, error) {
		return fake, nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = k.Close() })

	return k
}

func versionsOf(calls []azureCall) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.version)
	}

	return out
}
