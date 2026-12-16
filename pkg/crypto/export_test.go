package crypto

type (
	// AzureKeyClient exposes azureKeyClient so external tests can fake Azure.
	AzureKeyClient = azureKeyClient
)

// NewAzureVersionedKeyWithClient opens an [AzureVersionedKey] whose Azure client
// comes from mk rather than from ambient credentials.
var NewAzureVersionedKeyWithClient = newAzureVersionedKey
