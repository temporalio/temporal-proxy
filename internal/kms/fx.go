package kms

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.uber.org/fx"

	"go.temporal.io/proxy/internal/api"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/pkg/crypto"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

const (

	// testingKeyScheme addresses a local in-process key whose material is carried
	// in the URI itself, so it has to be redacted before a URI is logged.
	testingKeyScheme = "testing://"

	defaultNamespace = "default"
	rotationInterval = 10 * time.Second

	// unversionedAzureWrapWarning and unversionedAzureDecryptWarning are logged for
	// an unversioned azurekeyvault:// key, which Azure resolves to the latest
	// version on every call, so DEKs it wrapped break on the next rotation. A
	// decrypt-only key cannot be pinned to recover them, since pinning changes
	// the key ID the DEKs carry.
	unversionedAzureWrapWarning = "Azure Key Vault key has no pinned version; DEKs it wraps stop unwrapping " +
		"once the key rotates. Use azurekeyvault+versioned:// for new DEKs, and do not rotate this key " +
		"while payloads it wrapped are retained"
	unversionedAzureDecryptWarning = "Azure Key Vault decrypt key has no pinned version; it unwraps DEKs only " +
		"while the version that wrapped them is the latest, so do not rotate this key while those payloads " +
		"are retained"
)

// Module provides a *crypto.Vault whenever encryption keys are configured (a
// Default key policy is present) and, only while encryption is Enabled, runs
// background key rotation for the lifetime of the fx application. Building the
// vault from key presence rather than the Enabled flag lets encryption be
// turned off for new traffic while the vault stays available to open payloads
// sealed earlier: the proxy interceptor gates sealing on Enabled but always
// decrypts. With no key policy the vault is nil and no rotation runs.
var Module = fx.Options(
	fx.Provide(
		// One Reporter for the whole subsystem. Each NewReporter call registers its
		// collectors, and Prometheus rejects a duplicate registration, so the vault
		// and the key factory have to share an instance rather than build their own.
		func(p KMSParams) (*Reporter, error) {
			return NewReporter(p.Factory.ForSubsystem("encryption"))
		},
		func(p KMSParams, reporter *Reporter) *KeyFactory {
			return NewKeyFactory(p.Extensions, reporter, p.Logger)
		},
		func(p KMSParams, kf *KeyFactory, reporter *Reporter) (*crypto.Vault, error) {
			if p.Config.Encryption.Default == nil {
				return nil, nil
			}

			r, err := createKEKRegistry(
				p.Context,
				p.Lifecycle,
				p.Config,
				p.Logger,
				kf,
			)
			if err != nil {
				return nil, err
			}

			v, err := createVault(p.Config, r, reporter, p.Logger)
			if err != nil {
				_ = r.Close()
				return nil, err
			}

			return v, nil
		},
	),
	fx.Invoke(func(p KMSParams, v *crypto.Vault) {
		// A vault is built from key presence, not from Enabled, so Enabled with no
		// configured key yields no vault and nothing to rotate.
		if !p.Config.Encryption.Enabled || v == nil {
			return
		}

		ctx, cancel := context.WithCancel(p.Context)

		p.Lifecycle.Append(fx.Hook{
			OnStart: func(context.Context) error {
				go runRotation(ctx, v, rotationInterval, p.Logger)
				return nil
			},
			OnStop: func(context.Context) error {
				cancel()
				return nil
			},
		})
	}),
)

type (
	// KMSParams are the fx dependencies used to construct and run the vault.
	KMSParams struct {
		fx.In

		Context   context.Context
		Config    *config.Config
		Lifecycle fx.Lifecycle
		Logger    logger.Logger
		Factory   *metrics.Factory

		// Extensions supplies the connections behind "extension://" key URIs.
		Extensions api.Connections
	}

	// vaultRefresher is the subset of *crypto.Vault the rotation loop depends
	// on. It exists so runRotation can be exercised with a stub vault and a fake
	// clock.
	vaultRefresher interface {
		Refresh() error
	}
)

// runRotation refreshes v once immediately, then again on every interval until
// ctx is cancelled. A failed refresh is logged and does not stop the loop, so a
// transient KMS outage does not permanently halt rotation. It is intended to
// run in its own goroutine for the lifetime of the process.
func runRotation(ctx context.Context, v vaultRefresher, interval time.Duration, log logger.Logger) {
	refresh := func() {
		// Debug, not Info: this fires every interval for the life of the process,
		// so at Info it would flood logs even when nothing rotates.
		log.Debug("Rotating expired keys")
		if err := v.Refresh(); err != nil {
			log.Warn("Key rotation failed", tag.Error(err))
		}
	}

	refresh()

	t := time.NewTicker(interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Debug("Stopping key rotation routine")
			return
		case <-t.C:
			refresh()
		}
	}
}

// createVault builds a vault from the registry, applying the configured cache
// size, namespace binding mode, and, when a default key policy is set, its DEK
// duration and renewal lead time. A disabled cache is logged, since every Open
// then costs a KEK round trip and the cache metrics read zero whether the cache
// is off or merely idle.
func createVault(
	c *config.Config,
	r *crypto.KEKRegistry,
	reporter *Reporter,
	log logger.Logger,
) (*crypto.Vault, error) {
	size := c.Encryption.DEKCacheSize()
	if size == 0 {
		log.Warn("DEK cache is disabled by cacheSize: 0; every payload opened costs a KEK unwrap")
	}

	mode, err := c.Encryption.NamespaceBinding.Mode()
	if err != nil {
		return nil, fmt.Errorf("invalid encryption.namespaceBinding: %w", err)
	}

	opts := make([]crypto.VaultOption, 0, 4+len(c.Encryption.Overrides))
	opts = append(opts,
		crypto.WithCacheSize(size),
		crypto.WithObserver(reporter),
		crypto.WithBindingMode(mode),
	)

	if dp := c.Encryption.Default; dp != nil {
		opts = append(opts, crypto.WithDefaultKeyConfig(crypto.KeyConfig{
			Duration:    dp.Duration,
			RenewBefore: dp.RenewBefore,
		}))
	}

	// Each override carries its own DEK lifetime; register it so the override
	// namespace rotates on its own schedule rather than inheriting the default.
	for _, ns := range slices.Sorted(maps.Keys(c.Encryption.Overrides)) {
		policy := c.Encryption.Overrides[ns]
		opts = append(opts, crypto.WithKeyConfig(ns, crypto.KeyConfig{
			Duration:    policy.Duration,
			RenewBefore: policy.RenewBefore,
		}))
	}

	v, err := crypto.NewVault(r, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create crypto vault: %w", err)
	}

	return v, nil
}

// createKEKRegistry opens the configured KEKs and assembles a registry,
// registering an fx OnStop hook that closes the registry (and its KEKs) on
// shutdown.
func createKEKRegistry(
	ctx context.Context,
	lc fx.Lifecycle,
	c *config.Config,
	logger logger.Logger,
	kf *KeyFactory,
) (*crypto.KEKRegistry, error) {
	opts := []crypto.KEKRegistryOption{}
	if dp := c.Encryption.Default; dp != nil {
		res, err := keyPolicyRegistryOpts(ctx, dp, logger, defaultNamespace, true, kf)
		if err != nil {
			return nil, err
		}

		opts = append(opts, res...)
	}

	// Sort the namespace keys so keys open in a deterministic order (steadier
	// logs and, on a partial failure, a repeatable point of failure).
	for _, ns := range slices.Sorted(maps.Keys(c.Encryption.Overrides)) {
		policy := c.Encryption.Overrides[ns]
		res, err := keyPolicyRegistryOpts(ctx, &policy, logger, ns, false, kf)
		if err != nil {
			return nil, err
		}

		opts = append(opts, res...)
	}

	registry, err := crypto.NewKEKRegistry(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create KEK registry: %w", err)
	}

	lc.Append(fx.Hook{
		// NB: Ensure we close the registry on shutdown
		OnStop: func(context.Context) error { return registry.Close() },
	})

	return registry, nil
}

// keyPolicyRegistryOpts turns a single key policy into registry options for the
// given namespace: the policy's primary URI becomes an encryption key and every
// DecryptURIs entry is registered decrypt-only. When asDefault is true the
// primary is registered as the registry's fallback default key; otherwise it is
// bound to ns. asDefault is passed explicitly rather than inferred from ns so an
// override for the literal "default" namespace registers a namespace key instead
// of clobbering the configured default.
func keyPolicyRegistryOpts(
	ctx context.Context,
	p *config.KeyPolicy,
	log logger.Logger,
	ns string,
	asDefault bool,
	kf *KeyFactory,
) ([]crypto.KEKRegistryOption, error) {
	opts := []crypto.KEKRegistryOption{}
	keys, err := createKEKs(ctx, p, log, ns, kf)
	if err != nil {
		return nil, err
	}

	// NB: KeyPolicy.URI is required and therefore this will never be out of bounds.
	if asDefault {
		opts = append(opts, crypto.WithDefaultKey(keys[0]))
	} else {
		opts = append(opts, crypto.WithKeyForNamespace(ns, keys[0]))
	}

	for i := 1; i < len(keys); i++ {
		opts = append(opts, crypto.WithDecryptOnlyKey(keys[i]))
	}

	return opts, nil
}

// createKEKs opens the policy's primary URI followed by each of its DecryptURIs,
// returning the KEKs in that order. The primary key is always element zero. If
// any key fails to open, every key opened so far is closed before returning, so
// a partial failure leaks no keepers.
func createKEKs(
	ctx context.Context,
	p *config.KeyPolicy,
	log logger.Logger,
	ns string,
	kf *KeyFactory,
) (_ []crypto.KEK, err error) {
	log = log.With(tag.String("namespace", ns))
	keys := make([]crypto.KEK, 0, len(p.DecryptURIs)+1)

	defer func() {
		if err != nil {
			for _, k := range keys {
				_ = k.Close()
			}
		}
	}()

	mkKey := func(uri *url.URL) error {
		log.Info("Registering crypto key", tag.String("uri", safeKeyString(uri.String())))
		k, err := kf.Create(ctx, uri.String())
		if err != nil {
			return err
		}

		keys = append(keys, k)
		return nil
	}

	if err = mkKey(&p.URI); err != nil {
		return nil, err
	}

	if unversionedAzureKey(&p.URI) {
		log.Warn(unversionedAzureWrapWarning, tag.String("uri", p.URI.String()))
	}

	for _, uri := range p.DecryptURIs {
		if err = mkKey(&uri); err != nil {
			return nil, err
		}

		if unversionedAzureKey(&uri) {
			log.Warn(unversionedAzureDecryptWarning, tag.String("uri", uri.String()))
		}
	}

	return keys, nil
}

// unversionedAzureKey reports whether u is an azurekeyvault:// URI naming a key
// without a version, which Azure resolves to whatever version is latest.
func unversionedAzureKey(u *url.URL) bool {
	if !strings.EqualFold(u.Scheme, "azurekeyvault") {
		return false
	}

	name, ok := strings.CutPrefix(strings.TrimSuffix(u.Path, "/"), "/keys/")

	return ok && name != "" && !strings.Contains(name, "/")
}
