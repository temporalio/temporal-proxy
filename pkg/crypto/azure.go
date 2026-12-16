package crypto

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azkeys"
)

const (
	// azureVersionedScheme addresses an Azure Key Vault key by name only, wrapping
	// with its latest version and unwrapping with whichever version wrapped.
	azureVersionedScheme = "azurekeyvault+versioned"

	// azureWrapFormatV1 leads every DEK an [AzureVersionedKey] wraps. The bytes are
	// persisted in workflow history, so this layout can never change; a new one
	// needs a new format byte.
	azureWrapFormatV1 byte = 0x01

	// azureMaxVersionLen bounds the recorded version. Key Vault versions are 32
	// hex characters, so anything near this is corrupt input.
	azureMaxVersionLen = 256
)

// azureAlgorithms are the algorithms an AzureVersionedKey accepts. Only RSA-OAEP
// fits: the symmetric algorithms return an IV and tag this key does not keep,
// and RSA1_5 is the weak padding no new key should start on.
var azureAlgorithms = []azkeys.EncryptionAlgorithm{
	azkeys.EncryptionAlgorithmRSAOAEP,
	azkeys.EncryptionAlgorithmRSAOAEP256,
}

type (
	// AzureVersionedKey is a KEK backed by an Azure Key Vault key that may be
	// rotated in place. Azure ciphertext does not say which key version produced
	// it, so each wrapped DEK records the version Azure reports, laid out as
	// [0x01][uvarint version length][version][RSA ciphertext], and unwrapping asks
	// for that version.
	AzureVersionedKey struct {
		id     string
		name   string
		alg    azkeys.EncryptionAlgorithm
		client azureKeyClient
	}

	// azureKeyClient is the part of [*azkeys.Client] an AzureVersionedKey uses.
	azureKeyClient interface {
		Encrypt(
			ctx context.Context,
			name, version string,
			params azkeys.KeyOperationParameters,
			opts *azkeys.EncryptOptions,
		) (azkeys.EncryptResponse, error)
		Decrypt(
			ctx context.Context,
			name, version string,
			params azkeys.KeyOperationParameters,
			opts *azkeys.DecryptOptions,
		) (azkeys.DecryptResponse, error)
	}
)

// NewAzureVersionedKey opens the key addressed by an
// "azurekeyvault+versioned://VAULT.vault.azure.net/keys/NAME" URI, authenticating
// with Azure's default credential chain. The URI must not pin a version; an
// optional "algorithm" query parameter, RSA-OAEP or RSA-OAEP-256, defaults to
// the latter.
func NewAzureVersionedKey(_ context.Context, uri string) (KEK, error) {
	return newAzureVersionedKey(uri, func(vaultURL string) (azureKeyClient, error) {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, err
		}

		return azkeys.NewClient(vaultURL, cred, nil)
	})
}

// ID returns the key URI exactly as configured.
func (k *AzureVersionedKey) ID() string {
	return k.id
}

// Encrypt wraps dek with the key's latest version and records that version in
// the result. The namespace is unused, as with [CloudKey].
func (k *AzureVersionedKey) Encrypt(ctx context.Context, _ string, dek []byte) ([]byte, error) {
	alg := k.alg
	res, err := k.client.Encrypt(ctx, k.name, "", azkeys.KeyOperationParameters{Algorithm: &alg, Value: dek}, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to wrap DEK with %s: %w", k.id, err)
	}

	var version string
	if res.KID != nil {
		version = res.KID.Version()
	}

	if version == "" || len(version) > azureMaxVersionLen {
		return nil, fmt.Errorf("no usable key version reported by Azure wrapping a DEK with %s", k.id)
	}

	if len(res.Result) == 0 {
		return nil, fmt.Errorf("no ciphertext returned by Azure wrapping a DEK with %s", k.id)
	}

	out := make([]byte, 0, 1+binary.MaxVarintLen64+len(version)+len(res.Result))
	out = append(out, azureWrapFormatV1)
	out = binary.AppendUvarint(out, uint64(len(version)))
	out = append(out, version...)

	return append(out, res.Result...), nil
}

// Decrypt unwraps a DEK produced by Encrypt using the key version recorded in
// it. Malformed input is rejected before anything is sent to Azure.
func (k *AzureVersionedKey) Decrypt(ctx context.Context, wrapped []byte) ([]byte, error) {
	version, ct, err := splitAzureWrapped(wrapped)
	if err != nil {
		return nil, fmt.Errorf("invalid DEK wrapped by %s: %w", k.id, err)
	}

	alg := k.alg
	res, err := k.client.Decrypt(ctx, k.name, version, azkeys.KeyOperationParameters{Algorithm: &alg, Value: ct}, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to unwrap DEK with %s version %s: %w", k.id, version, err)
	}

	return res.Result, nil
}

// Close is a no-op; the Azure client holds nothing that needs releasing.
func (k *AzureVersionedKey) Close() error {
	return nil
}

// newAzureVersionedKey parses uri and builds the key's client with mk, which is
// handed the vault's base URL.
func newAzureVersionedKey(uri string, mk func(vaultURL string) (azureKeyClient, error)) (*AzureVersionedKey, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return nil, fmt.Errorf("failed to parse URI: %s, %w", uri, err)
	}

	if !strings.EqualFold(u.Scheme, azureVersionedScheme) {
		return nil, fmt.Errorf("unexpected scheme %q for an %s key: %s", u.Scheme, azureVersionedScheme, uri)
	}

	if u.Host == "" {
		return nil, fmt.Errorf("key URI must name a key vault host: %s", uri)
	}

	name, ok := strings.CutPrefix(strings.TrimSuffix(u.Path, "/"), "/keys/")
	if !ok || name == "" {
		return nil, fmt.Errorf("key URI must address a key as /keys/<name>: %s", uri)
	}

	if strings.Contains(name, "/") {
		return nil, fmt.Errorf("key URI must not pin a key version; the version is tracked per DEK: %s", uri)
	}

	alg := azkeys.EncryptionAlgorithmRSAOAEP256
	for param, vals := range u.Query() {
		if param != "algorithm" {
			return nil, fmt.Errorf("unsupported query parameter %q in key URI: %s", param, uri)
		}

		if len(vals) > 0 && vals[0] != "" {
			alg = azkeys.EncryptionAlgorithm(vals[0])
		}
	}

	if !slices.Contains(azureAlgorithms, alg) {
		return nil, fmt.Errorf("unsupported algorithm %q in key URI (want %s or %s): %s",
			alg, azkeys.EncryptionAlgorithmRSAOAEP, azkeys.EncryptionAlgorithmRSAOAEP256, uri)
	}

	client, err := mk("https://" + u.Host + "/")
	if err != nil {
		return nil, fmt.Errorf("failed to create Azure Key Vault client for %s: %w", uri, err)
	}

	return &AzureVersionedKey{
		id:     uri,
		name:   name,
		alg:    alg,
		client: client,
	}, nil
}

// splitAzureWrapped separates a wrapped DEK into the key version that wrapped it
// and Azure's ciphertext.
func splitAzureWrapped(b []byte) (string, []byte, error) {
	if len(b) == 0 {
		return "", nil, errors.New("empty")
	}

	if b[0] != azureWrapFormatV1 {
		return "", nil, fmt.Errorf("unknown format 0x%02x", b[0])
	}

	// A non-minimal encoding is rejected so each version has exactly one header.
	n, read := binary.Uvarint(b[1:])
	if read <= 0 || read != len(binary.AppendUvarint(nil, n)) {
		return "", nil, errors.New("malformed version length")
	}

	rest := b[1+read:]
	switch {
	case n == 0 || n > azureMaxVersionLen:
		return "", nil, fmt.Errorf("version length %d out of range", n)
	case n >= uint64(len(rest)):
		return "", nil, errors.New("truncated")
	}

	return string(rest[:n]), rest[n:], nil
}
