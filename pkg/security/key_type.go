// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"strings"

	"github.com/cockroachdb/errors"
)

// KeyType names the kind of private key `cockroach cert` generates for a
// new CA or leaf certificate. It is the value of the --key-type flag. The
// zero value is not a valid key type; use ParseKeyType or one of the
// constants.
type KeyType string

const (
	// KeyTypeRSA generates an RSA key whose size is given separately (the
	// --key-size flag).
	KeyTypeRSA KeyType = "rsa"
	// KeyTypeECDSAP384 generates an ECDSA key on the NIST P-384 curve.
	KeyTypeECDSAP384 KeyType = "ecdsa-p384"
)

// KeyTypes returns every supported KeyType, in the order ParseKeyType's error
// message lists them. The --key-type help text (cliflags.KeyType) lists the
// types by hand, so it must be updated when a type is added.
func KeyTypes() []KeyType {
	return []KeyType{KeyTypeRSA, KeyTypeECDSAP384}
}

// ParseKeyType parses a key type name, ignoring case and surrounding spaces.
func ParseKeyType(s string) (KeyType, error) {
	normalized := KeyType(strings.ToLower(strings.TrimSpace(s)))
	valid := make([]string, 0, len(KeyTypes()))
	for _, kt := range KeyTypes() {
		if normalized == kt {
			return kt, nil
		}
		valid = append(valid, string(kt))
	}
	return "", errors.Newf("unknown key type %q; valid values: %s", s, strings.Join(valid, ", "))
}

// generateKey generates a new private key of the given type. rsaBits is the
// RSA modulus size and is ignored for other key types. The empty KeyType is
// rejected, so that a caller that forgets to choose a type fails instead of
// silently getting RSA.
func generateKey(keyType KeyType, rsaBits int) (crypto.Signer, error) {
	switch keyType {
	case KeyTypeRSA:
		return rsa.GenerateKey(rand.Reader, rsaBits)
	case KeyTypeECDSAP384:
		return ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	default:
		return nil, errors.Newf("unknown key type %q", keyType)
	}
}

// keyUsageFor returns the base key usage for a certificate whose subject
// public key is pub. keyEncipherment only makes sense for RSA, where the key
// can encrypt a TLS pre-master secret; RFC 5480 forbids it on ECDSA
// certificates, and strict validators reject certificates that carry it.
func keyUsageFor(pub crypto.PublicKey) x509.KeyUsage {
	if _, ok := pub.(*rsa.PublicKey); ok {
		return x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature
	}
	return x509.KeyUsageDigitalSignature
}
