// Package namespace maps namespace names between the local view clients use and
// the remote names an upstream Temporal Service registers. It compiles the
// prefix, suffix, and override rules once and rejects overrides that repeat a
// name, and carries each request's resolved [Identity] on its context so no
// later stage maps a name again.
// It is a leaf package and imports only the standard library.
package namespace
