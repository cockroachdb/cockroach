// Copyright 2022 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sessionrevival

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"slices"
	"time"

	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondatapb"
	"github.com/cockroachdb/cockroach/pkg/util/protoutil"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/redact"
	pbtypes "github.com/gogo/protobuf/types"
)

const tokenLifetime = 10 * time.Minute

// signingParams returns, for a tenant signing public key, the algorithm name
// recorded in the token payload, the x509 signature algorithm that verifies
// the token, and the hash to apply before signing (0 for Ed25519, which signs
// the message itself). Token creation and validation both derive their
// parameters from here, so they cannot disagree.
//
// For ECDSA the hash follows the curve, as it does when crypto/x509 signs a
// certificate. The payload records only the algorithm name; the verifier
// learns the curve, and so the hash, from the certificate's public key.
func signingParams(
	pub crypto.PublicKey,
) (x509.PublicKeyAlgorithm, x509.SignatureAlgorithm, crypto.Hash, error) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		return x509.Ed25519, x509.PureEd25519, crypto.Hash(0), nil
	case *ecdsa.PublicKey:
		switch k.Curve {
		case elliptic.P256():
			return x509.ECDSA, x509.ECDSAWithSHA256, crypto.SHA256, nil
		case elliptic.P384():
			return x509.ECDSA, x509.ECDSAWithSHA384, crypto.SHA384, nil
		case elliptic.P521():
			return x509.ECDSA, x509.ECDSAWithSHA512, crypto.SHA512, nil
		}
		if k.Curve != nil {
			return 0, 0, 0, errors.Newf("unsupported tenant signing key curve %s",
				redact.Safe(k.Curve.Params().Name))
		}
	}
	return 0, 0, 0, errors.Newf("unsupported tenant signing key type %T", pub)
}

// CreateSessionRevivalToken creates a token that can be used to log in
// the given user.
func CreateSessionRevivalToken(
	cm *security.CertificateManager, user username.SQLUsername,
) ([]byte, error) {
	cert, err := cm.GetTenantSigningCert()
	if err != nil {
		return nil, err
	}
	key, err := security.PEMToPrivateKey(cert.KeyFileContents)
	if err != nil {
		return nil, err
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return nil, errors.Newf("unsupported tenant signing key type %T", key)
	}
	// The algorithm comes from the key rather than from a certificate, so the
	// payload matches the signature even when the certificate file lists
	// several certificates during a key rotation.
	pub := signer.Public()
	pubAlg, _, hash, err := signingParams(pub)
	if err != nil {
		return nil, err
	}
	// Refuse to sign with a key that no certificate in the file vouches for:
	// this pod would reject its own token, and the error would surface only at
	// login, far from the misconfigured files.
	k, ok := pub.(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !slices.ContainsFunc(cert.ParsedCertificates, func(c *x509.Certificate) bool {
		return k.Equal(c.PublicKey)
	}) {
		return nil, errors.New("tenant signing key does not match any tenant signing certificate")
	}

	now := timeutil.Now()
	issuedAt, err := pbtypes.TimestampProto(now)
	if err != nil {
		return nil, err
	}
	expiresAt, err := pbtypes.TimestampProto(now.Add(tokenLifetime))
	if err != nil {
		return nil, err
	}

	payload := &sessiondatapb.SessionRevivalToken_Payload{
		User:      user.Normalized(),
		Algorithm: pubAlg.String(),
		IssuedAt:  issuedAt,
		ExpiresAt: expiresAt,
	}
	payloadBytes, err := protoutil.Marshal(payload)
	if err != nil {
		return nil, err
	}

	digest := payloadBytes
	if hash != 0 {
		h := hash.New()
		h.Write(payloadBytes)
		digest = h.Sum(nil)
	}
	signature, err := signer.Sign(rand.Reader, digest, hash)
	if err != nil {
		return nil, err
	}

	token := &sessiondatapb.SessionRevivalToken{
		Payload:   payloadBytes,
		Signature: signature,
	}
	tokenBytes, err := protoutil.Marshal(token)
	if err != nil {
		return nil, err
	}

	return tokenBytes, nil
}

// ValidateSessionRevivalToken checks if the given bytes are a valid
// session revival token for the user.
func ValidateSessionRevivalToken(
	cm *security.CertificateManager, user username.SQLUsername, tokenBytes []byte,
) error {
	cert, err := cm.GetTenantSigningCert()
	if err != nil {
		return err
	}

	token := &sessiondatapb.SessionRevivalToken{}
	payload := &sessiondatapb.SessionRevivalToken_Payload{}
	err = protoutil.Unmarshal(tokenBytes, token)
	if err != nil {
		return err
	}
	err = protoutil.Unmarshal(token.Payload, payload)
	if err != nil {
		return err
	}
	if err := validatePayloadContents(payload, user); err != nil {
		return err
	}

	// The certificate file may hold several certificates, e.g. the new and the
	// old one during a key rotation, so try every certificate whose key has the
	// token's algorithm.
	algorithmFound := false
	for _, c := range cert.ParsedCertificates {
		pubAlg, sigAlg, _, err := signingParams(c.PublicKey)
		if err != nil || pubAlg.String() != payload.Algorithm {
			continue
		}
		algorithmFound = true
		if err := c.CheckSignature(sigAlg, token.Payload, token.Signature); err == nil {
			return nil
		}
	}
	if !algorithmFound {
		return errors.Newf("no tenant signing certificate for algorithm %s", payload.Algorithm)
	}
	return errors.New("invalid signature")
}

func validatePayloadContents(
	payload *sessiondatapb.SessionRevivalToken_Payload, user username.SQLUsername,
) error {
	issuedAt, err := pbtypes.TimestampFromProto(payload.IssuedAt)
	if err != nil {
		return err
	}
	expiresAt, err := pbtypes.TimestampFromProto(payload.ExpiresAt)
	if err != nil {
		return err
	}

	now := timeutil.Now()
	if now.Before(issuedAt) {
		return errors.Errorf("token issue time is in the future (%v)", issuedAt)
	}
	if now.After(expiresAt) {
		return errors.Errorf("token expiration time is in the past (%v)", expiresAt)
	}
	// This check is so the token cannot be brute-forced by spoofing a very large
	// expiration date.
	if issuedAt.Add(tokenLifetime + 1*time.Minute).Before(expiresAt) {
		return errors.Errorf("token expiration time is too far in the future (%v)", expiresAt)
	}
	if user.Normalized() != payload.User {
		return errors.Errorf("token is for the wrong user %q, wanted %q", payload.User, user)
	}
	return nil
}
