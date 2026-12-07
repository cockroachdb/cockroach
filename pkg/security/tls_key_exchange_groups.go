// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security

import (
	"crypto/tls"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/cockroachdb/errors"
)

// PQCOnlyKeyExchangeGroups is the --tls-key-exchange-groups value that selects
// every post-quantum group in tlsKeyExchangeGroups. It must be the only entry.
const PQCOnlyKeyExchangeGroups = "pqc-only"

// tlsKeyExchangeGroups is the set of groups --tls-key-exchange-groups accepts,
// matched case-insensitively against tls.CurveID.String(). It is an explicit
// list rather than Go's default one so that an operator can name every group a
// node accepts, and so that a Go upgrade adding a group (such as MLKEM1024,
// which no client offers by default) does not silently widen what pqc-only
// selects.
var tlsKeyExchangeGroups = []tlsKeyExchangeGroup{
	{id: tls.X25519MLKEM768, postQuantum: true},
	{id: tls.X25519, postQuantum: false},
	{id: tls.CurveP256, postQuantum: false},
	{id: tls.CurveP384, postQuantum: false},
	{id: tls.CurveP521, postQuantum: false},
}

type tlsKeyExchangeGroup struct {
	id          tls.CurveID
	postQuantum bool
}

// tlsKeyExchangeGroupsConfig is a parsed --tls-key-exchange-groups value.
type tlsKeyExchangeGroupsConfig struct {
	// groups is applied as tls.Config.CurvePreferences. Go ignores its order.
	groups []tls.CurveID
	// tls13Only is set when every group is post-quantum. Go only negotiates
	// post-quantum groups under TLS 1.3, but would still complete a TLS 1.2
	// handshake that needs no key exchange group (RSA key transport, see
	// OldCipherSuites), so such configs must refuse TLS 1.2 outright.
	tls13Only bool
}

// tlsKeyExchangeConfig is the active key exchange group configuration, or nil
// to use Go's defaults. It is written at server startup (from the
// --tls-key-exchange-groups flag) and read by newBaseTLSConfig.
var tlsKeyExchangeConfig atomic.Pointer[tlsKeyExchangeGroupsConfig]

// SetTLSKeyExchangeGroupsConfigured parses and validates the
// --tls-key-exchange-groups value and stores it for every TLS config built
// afterwards by this package: the node's SQL, RPC and DB Console server configs
// and the client configs it uses to dial other nodes. cipherSuites is the
// --tls-cipher-suites value, which must contain a TLS 1.3 suite (if it is
// non-empty) when every group is post-quantum. cipherSuites must already have
// been validated by SetTLSCipherSuitesConfigured; an unknown name counts as not
// supporting TLS 1.3. An empty groups list restores Go's defaults.
//
// It must be called before any TLS config is built, because the
// CertificateManager caches its configs, and must not be called concurrently
// with config construction.
func SetTLSKeyExchangeGroupsConfigured(groups, cipherSuites []string) error {
	if len(groups) == 0 {
		tlsKeyExchangeConfig.Store(nil)
		return nil
	}

	isPQCOnly := func(name string) bool {
		return strings.EqualFold(strings.TrimSpace(name), PQCOnlyKeyExchangeGroups)
	}
	var selected []tlsKeyExchangeGroup
	switch {
	case len(groups) == 1 && isPQCOnly(groups[0]):
		for _, g := range tlsKeyExchangeGroups {
			if g.postQuantum {
				selected = append(selected, g)
			}
		}
	case slices.ContainsFunc(groups, isPQCOnly):
		return errors.New("pqc-only cannot be combined with other key exchange groups")
	default:
		for _, name := range groups {
			name = strings.TrimSpace(name)
			i := slices.IndexFunc(tlsKeyExchangeGroups, func(g tlsKeyExchangeGroup) bool {
				return strings.EqualFold(name, g.id.String())
			})
			if i < 0 {
				return errors.Newf("invalid TLS key exchange group %q; valid values: %s",
					name, errors.Safe(strings.Join(validTLSKeyExchangeGroupNames(), ", ")))
			}
			if !slices.Contains(selected, tlsKeyExchangeGroups[i]) {
				selected = append(selected, tlsKeyExchangeGroups[i])
			}
		}
	}

	cfg := tlsKeyExchangeGroupsConfig{
		tls13Only: !slices.ContainsFunc(selected, func(g tlsKeyExchangeGroup) bool { return !g.postQuantum }),
	}
	for _, g := range selected {
		cfg.groups = append(cfg.groups, g.id)
	}

	if cfg.tls13Only && len(cipherSuites) > 0 && !slices.ContainsFunc(cipherSuites, isTLS13CipherSuite) {
		return errors.New("--tls-key-exchange-groups allows only post-quantum groups, " +
			"which require TLS 1.3, but --tls-cipher-suites lists no TLS 1.3 cipher suite")
	}

	tlsKeyExchangeConfig.Store(&cfg)
	return nil
}

// validTLSKeyExchangeGroupNames returns the accepted values of
// --tls-key-exchange-groups, for error messages.
func validTLSKeyExchangeGroupNames() []string {
	names := []string{PQCOnlyKeyExchangeGroups}
	for _, g := range tlsKeyExchangeGroups {
		names = append(names, g.id.String())
	}
	return names
}

// isTLS13CipherSuite reports whether the named cipher suite can be used with
// TLS 1.3. Unknown names report false.
func isTLS13CipherSuite(name string) bool {
	for _, suites := range [][]*tls.CipherSuite{tls.CipherSuites(), tls.InsecureCipherSuites()} {
		for _, s := range suites {
			if s.Name == name {
				return slices.Contains(s.SupportedVersions, tls.VersionTLS13)
			}
		}
	}
	return false
}

// tlsKeyExchangeGroupsConfigured returns the stored --tls-key-exchange-groups
// configuration, or nil when Go's defaults apply.
func tlsKeyExchangeGroupsConfigured() *tlsKeyExchangeGroupsConfig {
	return tlsKeyExchangeConfig.Load()
}

// TLSKeyExchangeGroupsPostQuantumOnly reports whether the stored
// --tls-key-exchange-groups value contains only post-quantum groups (pqc-only
// included). It returns false when the flag is unset.
func TLSKeyExchangeGroupsPostQuantumOnly() bool {
	cfg := tlsKeyExchangeGroupsConfigured()
	return cfg != nil && cfg.tls13Only
}
