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
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/pem"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/certnames"
	"github.com/cockroachdb/cockroach/pkg/security/securitytest"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondatapb"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/protoutil"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	pbtypes "github.com/gogo/protobuf/types"
	"github.com/stretchr/testify/require"
)

func timestampProto(t *testing.T, ts time.Time) *pbtypes.Timestamp {
	p, err := pbtypes.TimestampProto(ts)
	require.NoError(t, err)
	return p
}

func TestValidatePayloadContents(t *testing.T) {
	now := timeutil.NowNoMono().Add(-1 * time.Second)
	username := username.MakeSQLUsernameFromPreNormalizedString("testuser")
	testCases := []struct {
		description string
		payload     *sessiondatapb.SessionRevivalToken_Payload
		valid       bool
		errorText   string
	}{
		{
			description: "valid token",
			payload: &sessiondatapb.SessionRevivalToken_Payload{
				User:      username.Normalized(),
				IssuedAt:  timestampProto(t, now),
				ExpiresAt: timestampProto(t, now.Add(tokenLifetime)),
			},
			valid: true,
		},
		{
			description: "username is incorrect",
			payload: &sessiondatapb.SessionRevivalToken_Payload{
				User:      "anotheruser",
				IssuedAt:  timestampProto(t, now),
				ExpiresAt: timestampProto(t, now.Add(tokenLifetime)),
			},
			valid:     false,
			errorText: "token is for the wrong user \"anotheruser\", wanted \"testuser\"",
		},
		{
			description: "issued at is in the future",
			payload: &sessiondatapb.SessionRevivalToken_Payload{
				User:      username.Normalized(),
				IssuedAt:  timestampProto(t, now.Add(1*time.Minute)),
				ExpiresAt: timestampProto(t, now.Add(tokenLifetime)),
			},
			valid:     false,
			errorText: fmt.Sprintf("token issue time is in the future (%v)", now.Add(1*time.Minute)),
		},
		{
			description: "expires at is in the past",
			payload: &sessiondatapb.SessionRevivalToken_Payload{
				User:      username.Normalized(),
				IssuedAt:  timestampProto(t, now.Add(-10*time.Minute)),
				ExpiresAt: timestampProto(t, now.Add(-1*time.Minute)),
			},
			valid:     false,
			errorText: fmt.Sprintf("token expiration time is in the past (%v)", now.Add(-1*time.Minute)),
		},
		{
			description: "expires at is too far away",
			payload: &sessiondatapb.SessionRevivalToken_Payload{
				User:      username.Normalized(),
				IssuedAt:  timestampProto(t, now),
				ExpiresAt: timestampProto(t, now.Add(1*time.Hour)),
			},
			valid:     false,
			errorText: fmt.Sprintf("token expiration time is too far in the future (%v)", now.Add(1*time.Hour)),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.description, func(t *testing.T) {
			err := validatePayloadContents(tc.payload, username)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.errorText)
			}
		})
	}
}

// newTenantCertsDir returns a certs directory holding the embedded test
// client certificate and key of tenantID. A tenant-scoped certificate manager
// refuses to load without them, so they are the minimum the tenant signing
// files below need beside them.
func newTenantCertsDir(t *testing.T, tenantID uint64) string {
	t.Helper()
	dir := t.TempDir()
	id := strconv.FormatUint(tenantID, 10)
	for _, name := range []string{certnames.TenantCertFilename(id), certnames.TenantKeyFilename(id)} {
		_, err := securitytest.RestrictedCopy(filepath.Join(certnames.EmbeddedCertsDir, name), dir, name)
		require.NoError(t, err)
	}
	return dir
}

// writeTenantSigningFiles writes signingKey to the tenant signing key file and
// a certificate file with one self-signed certificate per certKeys entry, in
// the given order, and returns a certificate manager that loaded them. Calling
// it again overwrites both files, which is how a key rotation is simulated.
func writeTenantSigningFiles(
	t *testing.T, dir string, tenantID uint64, signingKey crypto.Signer, certKeys ...crypto.Signer,
) *security.CertificateManager {
	t.Helper()
	id := strconv.FormatUint(tenantID, 10)
	certBlocks := make([]*pem.Block, 0, len(certKeys))
	for _, key := range certKeys {
		der, err := security.GenerateTenantSigningCert(key.Public(), key, time.Hour, tenantID)
		require.NoError(t, err)
		certBlocks = append(certBlocks, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	}
	require.NoError(t, security.WritePEMToFile(
		filepath.Join(dir, certnames.TenantSigningCertFilename(id)), 0644, true /* overwrite */, certBlocks...,
	))
	keyBlock, err := security.PrivateKeyToPEM(signingKey)
	require.NoError(t, err)
	require.NoError(t, security.WritePEMToFile(
		filepath.Join(dir, certnames.TenantSigningKeyFilename(id)), 0600, true /* overwrite */, keyBlock,
	))
	cm, err := security.NewCertificateManager(dir, security.CommandTLSSettings{}, security.ForTenant(tenantID))
	require.NoError(t, err)
	return cm
}

func unmarshalToken(
	t *testing.T, tokenBytes []byte,
) (*sessiondatapb.SessionRevivalToken, *sessiondatapb.SessionRevivalToken_Payload) {
	t.Helper()
	token := &sessiondatapb.SessionRevivalToken{}
	require.NoError(t, protoutil.Unmarshal(tokenBytes, token))
	payload := &sessiondatapb.SessionRevivalToken_Payload{}
	require.NoError(t, protoutil.Unmarshal(token.Payload, payload))
	return token, payload
}

// TestSessionRevivalTokenKeyTypes pins that tokens are created and validated
// with Ed25519 and ECDSA tenant signing keys, that any other key type or a key
// without a certificate is an error, and that a rotation keeps old tokens
// valid while the old certificate stays in the file.
func TestSessionRevivalTokenKeyTypes(t *testing.T) {
	defer leaktest.AfterTest(t)()

	tenantID := securitytest.EmbeddedTenantIDs()[0]
	user := username.MakeSQLUsernameFromPreNormalizedString("testuser")
	dir := newTenantCertsDir(t, tenantID)

	newEd25519 := func() crypto.Signer {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		return key
	}
	newECDSA := func(curve elliptic.Curve) crypto.Signer {
		key, err := ecdsa.GenerateKey(curve, rand.Reader)
		require.NoError(t, err)
		return key
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	// verifyECDSA checks an ECDSA signature over the digest of the payload
	// without going through the code under test, so a signer and a verifier
	// that agree on the wrong hash still fail here.
	verifyECDSA := func(digest func([]byte) []byte) func(crypto.PublicKey, []byte, []byte) bool {
		return func(pub crypto.PublicKey, payload, sig []byte) bool {
			return ecdsa.VerifyASN1(pub.(*ecdsa.PublicKey), digest(payload), sig)
		}
	}

	testCases := []struct {
		name              string
		key               crypto.Signer
		expectedAlgorithm string
		// expectedVerify verifies the signature outside the code under test.
		expectedVerify func(pub crypto.PublicKey, payload, sig []byte) bool
	}{
		{
			name:              "Ed25519",
			key:               newEd25519(),
			expectedAlgorithm: "Ed25519",
			expectedVerify: func(pub crypto.PublicKey, payload, sig []byte) bool {
				return ed25519.Verify(pub.(ed25519.PublicKey), payload, sig)
			},
		},
		{
			name:              "ECDSA P-256",
			key:               newECDSA(elliptic.P256()),
			expectedAlgorithm: "ECDSA",
			expectedVerify: verifyECDSA(func(b []byte) []byte {
				d := sha256.Sum256(b)
				return d[:]
			}),
		},
		{
			name:              "ECDSA P-384",
			key:               newECDSA(elliptic.P384()),
			expectedAlgorithm: "ECDSA",
			expectedVerify: verifyECDSA(func(b []byte) []byte {
				d := sha512.Sum384(b)
				return d[:]
			}),
		},
		{
			name:              "ECDSA P-521",
			key:               newECDSA(elliptic.P521()),
			expectedAlgorithm: "ECDSA",
			expectedVerify: verifyECDSA(func(b []byte) []byte {
				d := sha512.Sum512(b)
				return d[:]
			}),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cm := writeTenantSigningFiles(t, dir, tenantID, tc.key, tc.key)

			tokenBytes, err := CreateSessionRevivalToken(cm, user)
			require.NoError(t, err)
			token, payload := unmarshalToken(t, tokenBytes)
			require.Equal(t, tc.expectedAlgorithm, payload.Algorithm)
			require.True(t, tc.expectedVerify(tc.key.Public(), token.Payload, token.Signature))
			require.NoError(t, ValidateSessionRevivalToken(cm, user, tokenBytes))

			token.Signature[len(token.Signature)-1] ^= 0x01
			corrupted, err := protoutil.Marshal(token)
			require.NoError(t, err)
			require.EqualError(t, ValidateSessionRevivalToken(cm, user, corrupted), "invalid signature")
		})
	}

	t.Run("unsupported key type is an error", func(t *testing.T) {
		cm := writeTenantSigningFiles(t, dir, tenantID, rsaKey, rsaKey)

		_, err := CreateSessionRevivalToken(cm, user)
		require.ErrorContains(t, err, "unsupported tenant signing key type")
	})

	t.Run("unsupported ECDSA curve is an error", func(t *testing.T) {
		p224Key := newECDSA(elliptic.P224())
		cm := writeTenantSigningFiles(t, dir, tenantID, p224Key, p224Key)

		_, err := CreateSessionRevivalToken(cm, user)
		require.EqualError(t, err, "unsupported tenant signing key curve P-224")
	})

	t.Run("signing key without a certificate is an error", func(t *testing.T) {
		signingKey := newECDSA(elliptic.P384())
		for _, certKey := range []crypto.Signer{newECDSA(elliptic.P384()), newEd25519()} {
			cm := writeTenantSigningFiles(t, dir, tenantID, signingKey, certKey)

			_, err := CreateSessionRevivalToken(cm, user)
			require.EqualError(t, err, "tenant signing key does not match any tenant signing certificate")
		}
	})

	t.Run("rotation from Ed25519 to ECDSA P-384", func(t *testing.T) {
		edKey, ecKey := newEd25519(), newECDSA(elliptic.P384())

		cm := writeTenantSigningFiles(t, dir, tenantID, edKey, edKey)
		oldToken, err := CreateSessionRevivalToken(cm, user)
		require.NoError(t, err)

		// Phase 1: add the new certificate behind the old one, still signing
		// with the old key.
		cm = writeTenantSigningFiles(t, dir, tenantID, edKey, edKey, ecKey)
		require.NoError(t, ValidateSessionRevivalToken(cm, user, oldToken))

		// Phase 2: switch the key. The new token's algorithm comes from the key,
		// not from the first certificate, which is still the Ed25519 one.
		cm = writeTenantSigningFiles(t, dir, tenantID, ecKey, edKey, ecKey)
		require.NoError(t, ValidateSessionRevivalToken(cm, user, oldToken))
		newToken, err := CreateSessionRevivalToken(cm, user)
		require.NoError(t, err)
		_, payload := unmarshalToken(t, newToken)
		require.Equal(t, "ECDSA", payload.Algorithm)
		require.NoError(t, ValidateSessionRevivalToken(cm, user, newToken))

		// A certificate with an unsupported key is skipped, even when it comes
		// before the one that verifies the token.
		cm = writeTenantSigningFiles(t, dir, tenantID, ecKey, ecKey, rsaKey, edKey)
		require.NoError(t, ValidateSessionRevivalToken(cm, user, oldToken))

		// Phase 3: drop the old certificate.
		cm = writeTenantSigningFiles(t, dir, tenantID, ecKey, ecKey)
		require.EqualError(t, ValidateSessionRevivalToken(cm, user, oldToken),
			"no tenant signing certificate for algorithm Ed25519")
		require.NoError(t, ValidateSessionRevivalToken(cm, user, newToken))
	})

	t.Run("each certificate verifies with the hash of its own curve", func(t *testing.T) {
		p256Key, p384Key := newECDSA(elliptic.P256()), newECDSA(elliptic.P384())

		cm := writeTenantSigningFiles(t, dir, tenantID, p384Key, p384Key)
		tokenBytes, err := CreateSessionRevivalToken(cm, user)
		require.NoError(t, err)

		// The P-256 certificate has the same algorithm name but a different
		// hash, and is tried first.
		cm = writeTenantSigningFiles(t, dir, tenantID, p256Key, p256Key, p384Key)
		require.NoError(t, ValidateSessionRevivalToken(cm, user, tokenBytes))
	})

	t.Run("hand-built tokens", func(t *testing.T) {
		edKey, ecKey := newEd25519(), newECDSA(elliptic.P384())
		cm := writeTenantSigningFiles(t, dir, tenantID, ecKey, ecKey, edKey)
		now := timeutil.Now()
		signEd25519 := func(algorithm string) []byte {
			payloadBytes, err := protoutil.Marshal(&sessiondatapb.SessionRevivalToken_Payload{
				User:      user.Normalized(),
				Algorithm: algorithm,
				IssuedAt:  timestampProto(t, now),
				ExpiresAt: timestampProto(t, now.Add(time.Minute)),
			})
			require.NoError(t, err)
			tokenBytes, err := protoutil.Marshal(&sessiondatapb.SessionRevivalToken{
				Payload:   payloadBytes,
				Signature: ed25519.Sign(edKey.(ed25519.PrivateKey), payloadBytes),
			})
			require.NoError(t, err)
			return tokenBytes
		}

		// A token signed with ed25519.Sign over an Ed25519 payload, as binaries
		// without ECDSA support produce it, stays valid.
		require.NoError(t, ValidateSessionRevivalToken(cm, user, signEd25519("Ed25519")))
		// An Ed25519 signature under an ECDSA payload is checked only against the
		// ECDSA certificate, never steered onto the Ed25519 one.
		require.EqualError(t, ValidateSessionRevivalToken(cm, user, signEd25519("ECDSA")),
			"invalid signature")
	})
}
