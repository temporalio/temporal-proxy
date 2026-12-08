package config

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.temporal.io/proxy/pkg/crypto"
	"go.temporal.io/proxy/pkg/validation"
)

const (
	// extensionKeyScheme addresses a key served by a configured extension server,
	// as "extension://<server>/<key>". The host names an entry in ExtensionServers.
	extensionKeyScheme = "extension"

	// The encryption.namespaceBinding values, in rollout order.
	NamespaceBindingOff        NamespaceBinding = "off"
	NamespaceBindingPermissive NamespaceBinding = "permissive"
	NamespaceBindingStrict     NamespaceBinding = "strict"
)

// validKeySchemes includes all built-in schemes and our extra extension one.
var validKeySchemes = append(crypto.DefaultSchemes(), extensionKeyScheme)

type (
	// Encryption configures envelope encryption of payloads. When Enabled, a
	// Default key policy is required and governs how DEKs are provisioned and
	// rotated. CacheSize bounds the in-memory DEK cache; see [Encryption.DEKCacheSize]
	// for what an absent one means. Overrides maps a namespace to a key policy
	// that supersedes Default for that namespace; the keys are pre-translation
	// (local) namespace names, matching the namespace the vault seals under at
	// request time. Failures also seals the message and stack trace of outbound
	// failures, the way the Temporal SDK's EncodeCommonAttributes does; it requires
	// Enabled. SkipEncodings lists payload encodings already encrypted before they
	// reach the proxy, which are forwarded unsealed. NamespaceBinding selects how
	// sealed payloads are bound to their namespace; it applies whether or not
	// Enabled is set, since a decrypt-only proxy still opens payloads.
	Encryption struct {
		Enabled   bool                 `yaml:"enabled"`
		Failures  bool                 `yaml:"failures"`
		CacheSize *int                 `yaml:"cacheSize"`
		Default   *KeyPolicy           `yaml:"default"`
		Overrides map[string]KeyPolicy `yaml:"overrides"`
		// NexusEndpoints configures dedicated key policies by Nexus Endpoint name.
		NexusEndpoints   map[string]KeyPolicy `yaml:"nexusEndpoints"`
		SkipEncodings    []string             `yaml:"skipEncodings"`
		NamespaceBinding NamespaceBinding     `yaml:"namespaceBinding"`
	}

	// NamespaceBinding is the encryption.namespaceBinding setting: "off",
	// "permissive", or "strict", required whenever encryption keys are configured.
	// See [crypto.BindingMode] for what each one seals and opens.
	NamespaceBinding string

	// KeyPolicy describes the KMS key backing a DEK and its rotation schedule.
	// URI is the primary key used to wrap new DEKs; DecryptURIs are additional
	// keys accepted when unwrapping existing DEKs (for example, during key
	// migration). Duration is a DEK's lifetime and RenewBefore is the lead time
	// before that lifetime elapses at which rotation begins.
	KeyPolicy struct {
		URI         url.URL       `yaml:"uri"`
		DecryptURIs []url.URL     `yaml:"decryptURIs"`
		Duration    time.Duration `yaml:"duration"`
		RenewBefore time.Duration `yaml:"renewBefore"`
	}
)

// DEKCacheSize is the DEK cache size to apply: the configured size when there is
// one, and [crypto.DefaultCacheSize] when the field is absent. Zero disables the
// cache, so every Open unwraps its DEK through the KEK.
func (e *Encryption) DEKCacheSize() int {
	if e == nil || e.CacheSize == nil {
		return crypto.DefaultCacheSize
	}

	return *e.CacheSize
}

// Validate requires a non-negative cache size, a known namespaceBinding (set
// whenever a Default is), a Default policy whenever encryption is Enabled, and
// (when a Default is present
// at all) that the policy itself is valid. Every Overrides entry needs a
// namespace and a valid policy.
func (e *Encryption) Validate() error {
	rules := []validation.Rule{
		// Checked through the accessor rather than the field, so an absent size is
		// the default (which passes) while a negative one still fails, without
		// dereferencing a pointer that may not be there.
		validation.Field("cacheSize", e.DEKCacheSize(), validation.GTE(0)),
		validation.Field("namespaceBinding", e.NamespaceBinding, func(b NamespaceBinding) error {
			// Required wherever a vault is built, so an upgrade with legacy payloads
			// fails here rather than at the first payload strict would refuse.
			if b == "" {
				if e.Default == nil {
					return nil
				}

				return errors.New(`required when encryption keys are configured; set "off" if payloads ` +
					`sealed by an earlier release may still be read, or "strict" for a new deployment ` +
					`(see "Namespace binding" in the README)`)
			}

			_, err := b.Mode()
			return err
		}),
		validation.WhenRules(
			func() bool { return e.Enabled },
			validation.Field("default", e.Default, validation.Required[*KeyPolicy]()),
		),
		validation.Field("failures", e.Failures, func(on bool) error {
			if on && !e.Enabled {
				return errors.New("requires encryption to be enabled")
			}

			return nil
		}),
		validation.WhenNested(func() bool { return e.Default != nil }, "default", e.Default),
	}

	// Sort the namespace keys so error ordering is deterministic across runs.
	for _, ns := range slices.Sorted(maps.Keys(e.Overrides)) {
		policy := e.Overrides[ns]
		subject := fmt.Sprintf("overrides[%s]", ns)
		rules = append(rules,
			validation.Field(subject, ns, validation.Required[string]()),
			validation.Nested(subject, &policy),
		)
	}

	for _, endpoint := range slices.Sorted(maps.Keys(e.NexusEndpoints)) {
		policy := e.NexusEndpoints[endpoint]
		subject := fmt.Sprintf("nexusEndpoints[%s]", endpoint)
		rules = append(rules, validation.Field(subject, endpoint, validation.Required[string]()), validation.Nested(subject, &policy))
	}
	if len(e.NexusEndpoints) > 0 {
		rules = append(rules, validation.Field("default", e.Default, validation.Required[*KeyPolicy]()))
	}

	rules = append(rules,
		validation.Field("skipEncodings", e.SkipEncodings, validation.Unique[string]()),
		validation.Children("skipEncodings", e.SkipEncodings, nonBlankEncoding()),
	)

	return validation.Validate("", rules...)
}

// RequireKey fails unless a Default key policy is configured, whether or not
// encryption is Enabled.
func (e *Encryption) RequireKey() error {
	return validation.Validate(
		"encryption",
		validation.Field("default", e.Default, func(p *KeyPolicy) error {
			if p == nil {
				return errors.New("a key is required when encryption is required")
			}

			return nil
		}),
	)
}

// Mode maps b to the vault's binding mode. An absent value is an error rather
// than a default, since the right mode depends on whether earlier payloads exist.
// It is the only place the spellings are known, so validation and vault
// construction cannot disagree about them.
func (b NamespaceBinding) Mode() (crypto.BindingMode, error) {
	switch b {
	case "":
		return 0, errors.New("mode is not set, expected one of off, permissive, strict")
	case NamespaceBindingOff:
		return crypto.BindingOff, nil
	case NamespaceBindingPermissive:
		return crypto.BindingPermissive, nil
	case NamespaceBindingStrict:
		return crypto.BindingStrict, nil
	}

	return 0, fmt.Errorf("unknown mode %q, expected one of off, permissive, strict", string(b))
}

// Validate requires a valid primary and decrypt key URIs, a positive Duration,
// and a RenewBefore in [0, Duration) so rotation is scheduled strictly before a
// DEK expires. The upper bound mirrors the crypto vault's own invariant.
func (p *KeyPolicy) Validate() error {
	var zd time.Duration

	return validation.Validate(
		"",
		validation.Field("uri", p.URI, validKeyURI()),
		validation.Children("decryptURIs", p.DecryptURIs, validKeyURIRef()),
		validation.Field("duration", p.Duration, validation.GT(zd)),
		validation.Field("renewBefore", p.RenewBefore, validation.GTE(zd), validation.LT(p.Duration)),
	)
}

// referentialRules checks that every "extension://" key URI names a configured
// extension server, given the set of known names. Each failure is stamped with
// the referring policy's YAML path so it lands on the right key (e.g.
// "encryption.default"/"uri" or "encryption.overrides[payments]"/"decryptURIs[1]").
// Non-extension URIs are skipped; their scheme is already checked by validKeyURI.
// The rules are appended at the Config level, where the full set of names is
// known.
func (e *Encryption) referentialRules(known map[string]struct{}) []validation.Rule {
	var rules []validation.Rule

	policy := func(subject string, p *KeyPolicy) {
		rules = append(rules, extensionRef(subject, "uri", &p.URI, known))
		for i := range p.DecryptURIs {
			rules = append(rules, extensionRef(subject, fmt.Sprintf("decryptURIs[%d]", i), &p.DecryptURIs[i], known))
		}
	}

	if e.Default != nil {
		policy("encryption.default", e.Default)
	}

	// Sorted so error ordering is deterministic across runs, matching Validate.
	for _, ns := range slices.Sorted(maps.Keys(e.Overrides)) {
		p := e.Overrides[ns]
		policy(fmt.Sprintf("encryption.overrides[%s]", ns), &p)
	}

	for _, endpoint := range slices.Sorted(maps.Keys(e.NexusEndpoints)) {
		p := e.NexusEndpoints[endpoint]
		policy(fmt.Sprintf("encryption.nexusEndpoints[%s]", endpoint), &p)
	}

	return rules
}

// extensionRef builds a Rule reporting an extension key URI whose host names no
// configured extension server. A URI with another scheme, or with no host at
// all, yields nothing: the former is not a reference and the latter is reported
// by the scheme check.
func extensionRef(subject, field string, u *url.URL, known map[string]struct{}) validation.Rule {
	return func() validation.Errors {
		if !strings.EqualFold(u.Scheme, extensionKeyScheme) || u.Host == "" {
			return nil
		}

		if _, ok := known[u.Host]; ok {
			return nil
		}

		return validation.Errors{{
			Subject: subject,
			Field:   field,
			Message: fmt.Sprintf("unknown extension server: %s", u.Host),
		}}
	}
}

// validKeyURI adapts validKeyURIRef to a by-value url.URL so it can check the
// KeyPolicy.URI field directly.
func validKeyURI() validation.Check[url.URL] {
	ref := validKeyURIRef()
	return func(u url.URL) error {
		return ref(&u)
	}
}

// validKeyURIRef rejects a key URI whose scheme is not one of the supported KMS
// providers, and an extension URI that names no server. The scheme match is
// case-insensitive. The empty-host case is checked here because
// referentialRules reports unknown server names and a missing host has none.
func validKeyURIRef() validation.Check[*url.URL] {
	return func(u *url.URL) error {
		if !slices.Contains(validKeySchemes, strings.ToLower(u.Scheme)) {
			return fmt.Errorf(
				"invalid key URI: %s, valid schemes: [%s]",
				u.String(),
				strings.Join(validKeySchemes, ","),
			)
		}

		if strings.EqualFold(u.Scheme, extensionKeyScheme) && u.Host == "" {
			return fmt.Errorf("extension key URI must name an extension server: %s", u)
		}

		return nil
	}
}

// nonBlankEncoding rejects a blank skipEncodings entry, which would match every
// payload that carries no encoding at all.
func nonBlankEncoding() validation.Check[*string] {
	return func(s *string) error {
		if *s == "" {
			return errors.New("must not be blank")
		}

		return nil
	}
}
