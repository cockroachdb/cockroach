// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/certnames"
	"github.com/cockroachdb/cockroach/pkg/security/securityassets"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

// TestGenerateCertsKeyType checks the keys and certificates that the
// Create*Pair functions write for every combination of CA and leaf key type.
func TestGenerateCertsKeyType(t *testing.T) {
	defer leaktest.AfterTest(t)()
	// Do not mock cert access for this test.
	securityassets.ResetLoader()
	defer ResetTest()

	const tenantID = 10
	tenantName := strconv.Itoa(tenantID)
	hosts := []string{"localhost"}

	for _, caType := range security.KeyTypes() {
		for _, leafType := range security.KeyTypes() {
			t.Run(fmt.Sprintf("ca=%s/leaf=%s", caType, leafType), func(t *testing.T) {
				dir := t.TempDir()
				caKey := filepath.Join(dir, certnames.EmbeddedCAKey)
				uiCAKey := filepath.Join(dir, certnames.EmbeddedUICAKey)
				tenantCAKey := filepath.Join(dir, certnames.EmbeddedTenantCAKey)

				require.NoError(t, security.CreateCAPair(
					dir, caKey, caType, testKeySize, 96*time.Hour, false /* allowKeyReuse */, false, /* overwrite */
				))
				require.NoError(t, security.CreateNodePair(
					dir, caKey, leafType, testKeySize, 48*time.Hour, false /* overwrite */, hosts,
				))
				require.NoError(t, security.CreateClientPair(
					dir, caKey, leafType, testKeySize, 48*time.Hour, false, /* overwrite */
					username.RootUserName(), nil /* tenantIDs */, nil /* tenantNames */, true, /* wantPKCS8Key */
				))
				require.NoError(t, security.CreateUICAPair(
					dir, uiCAKey, caType, testKeySize, 96*time.Hour, false /* allowKeyReuse */, false, /* overwrite */
				))
				require.NoError(t, security.CreateUIPair(
					dir, uiCAKey, leafType, testKeySize, 48*time.Hour, false /* overwrite */, hosts,
				))
				require.NoError(t, security.CreateTenantCAPair(
					dir, tenantCAKey, caType, testKeySize, 96*time.Hour, false /* allowKeyReuse */, false, /* overwrite */
				))
				tenantPair, err := security.CreateTenantPair(
					dir, tenantCAKey, leafType, testKeySize, 48*time.Hour, tenantID, hosts,
				)
				require.NoError(t, err)
				require.NoError(t, security.WriteTenantPair(dir, tenantPair, false /* overwrite */))

				ca := checkCACert(t, dir, certnames.EmbeddedCACert, certnames.EmbeddedCAKey, caType)
				uiCA := checkCACert(t, dir, certnames.EmbeddedUICACert, certnames.EmbeddedUICAKey, caType)
				tenantCA := checkCACert(
					t, dir, certnames.EmbeddedTenantCACert, certnames.EmbeddedTenantCAKey, caType,
				)

				checkLeafCert(t, dir, certnames.EmbeddedNodeCert, certnames.EmbeddedNodeKey, ca, caType, leafType)
				checkLeafCert(t, dir, certnames.EmbeddedRootCert, certnames.EmbeddedRootKey, ca, caType, leafType)
				checkLeafCert(t, dir, certnames.UIServerCertFilename(), certnames.UIServerKeyFilename(),
					uiCA, caType, leafType)
				checkLeafCert(t, dir, certnames.TenantCertFilename(tenantName), certnames.TenantKeyFilename(tenantName),
					tenantCA, caType, leafType)

				nodeKeyBlock, _ := pem.Decode(readFile(t, dir, certnames.EmbeddedNodeKey))
				require.NotNil(t, nodeKeyBlock)
				wantBlockType := map[security.KeyType]string{
					security.KeyTypeRSA:       "RSA PRIVATE KEY",
					security.KeyTypeECDSAP384: "EC PRIVATE KEY",
				}[leafType]
				require.Equal(t, wantBlockType, nodeKeyBlock.Type)

				pkcs8Key, err := x509.ParsePKCS8PrivateKey(readFile(t, dir, certnames.EmbeddedRootKey+".pk8"))
				require.NoError(t, err)
				checkPrivateKeyType(t, pkcs8Key, leafType)
			})
		}
	}

	t.Run("reused ECDSA CA key keeps its type", func(t *testing.T) {
		dir := t.TempDir()
		caKeyPath := filepath.Join(dir, certnames.EmbeddedCAKey)

		ecKey, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		require.NoError(t, err)
		block, err := security.PrivateKeyToPEM(ecKey)
		require.NoError(t, err)
		require.NoError(t, security.WritePEMToFile(caKeyPath, 0600, false /* overwrite */, block))

		require.NoError(t, security.CreateCAPair(
			dir, caKeyPath, security.KeyTypeRSA, testKeySize, 96*time.Hour,
			true /* allowKeyReuse */, false, /* overwrite */
		))
		checkCACert(t, dir, certnames.EmbeddedCACert, certnames.EmbeddedCAKey, security.KeyTypeECDSAP384)
	})

	t.Run("ParseKeyType", func(t *testing.T) {
		for input, want := range map[string]security.KeyType{
			"rsa":          security.KeyTypeRSA,
			"ECDSA-P384":   security.KeyTypeECDSAP384,
			" ecdsa-p384 ": security.KeyTypeECDSAP384,
		} {
			got, err := security.ParseKeyType(input)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		_, err := security.ParseKeyType("dsa")
		require.EqualError(t, err, `unknown key type "dsa"; valid values: rsa, ecdsa-p384`)
		_, err = security.ParseKeyType("")
		require.EqualError(t, err, `unknown key type ""; valid values: rsa, ecdsa-p384`)
	})

	t.Run("empty key type is rejected", func(t *testing.T) {
		dir := t.TempDir()
		caKey := filepath.Join(dir, certnames.EmbeddedCAKey)
		require.NoError(t, security.CreateCAPair(
			dir, caKey, security.KeyTypeRSA, testKeySize, 96*time.Hour, false /* allowKeyReuse */, false, /* overwrite */
		))
		err := security.CreateNodePair(
			dir, caKey, security.KeyType(""), testKeySize, 48*time.Hour, false /* overwrite */, hosts,
		)
		require.ErrorContains(t, err, `unknown key type ""`)

		// Reusing the existing CA key generates no key, but the key type is
		// still checked.
		err = security.CreateCAPair(
			dir, caKey, security.KeyType(""), testKeySize, 96*time.Hour, true /* allowKeyReuse */, true, /* overwrite */
		)
		require.ErrorContains(t, err, `unknown key type ""`)
	})
}

func readFile(t *testing.T, dir, name string) []byte {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	return contents
}

// readCertAndKey parses the first certificate in certFile and the private key
// in keyFile, and checks that the certificate's public key matches the key.
func readCertAndKey(
	t *testing.T, dir, certFile, keyFile string,
) (*x509.Certificate, crypto.PrivateKey) {
	t.Helper()
	certs, err := security.PEMContentsToX509(readFile(t, dir, certFile))
	require.NoError(t, err)
	require.NotEmpty(t, certs)
	key, err := security.PEMToPrivateKey(readFile(t, dir, keyFile))
	require.NoError(t, err)
	signer, ok := key.(crypto.Signer)
	require.True(t, ok, "%s: %T is not a crypto.Signer", keyFile, key)
	pub, ok := signer.Public().(interface{ Equal(crypto.PublicKey) bool })
	require.True(t, ok, "%s: %T has no Equal method", keyFile, signer.Public())
	require.True(t, pub.Equal(certs[0].PublicKey), "%s does not hold the key of %s", keyFile, certFile)
	return certs[0], key
}

func checkPrivateKeyType(t *testing.T, key crypto.PrivateKey, keyType security.KeyType) {
	t.Helper()
	switch keyType {
	case security.KeyTypeRSA:
		rsaKey, ok := key.(*rsa.PrivateKey)
		require.True(t, ok, "expected an RSA key, got %T", key)
		require.Equal(t, testKeySize, rsaKey.N.BitLen())
	case security.KeyTypeECDSAP384:
		ecKey, ok := key.(*ecdsa.PrivateKey)
		require.True(t, ok, "expected an ECDSA key, got %T", key)
		require.Equal(t, elliptic.P384(), ecKey.Curve)
	default:
		t.Fatalf("unhandled key type %q", keyType)
	}
}

func publicKeyAlgorithmFor(keyType security.KeyType) x509.PublicKeyAlgorithm {
	if keyType == security.KeyTypeECDSAP384 {
		return x509.ECDSA
	}
	return x509.RSA
}

// signatureAlgorithmFor returns the algorithm Go picks when a CA of the given
// key type signs a certificate.
func signatureAlgorithmFor(caType security.KeyType) x509.SignatureAlgorithm {
	if caType == security.KeyTypeECDSAP384 {
		return x509.ECDSAWithSHA384
	}
	return x509.SHA256WithRSA
}

// leafKeyUsageFor returns the key usage of a leaf certificate. keyEncipherment
// is only valid on RSA certificates (RFC 5480).
func leafKeyUsageFor(keyType security.KeyType) x509.KeyUsage {
	if keyType == security.KeyTypeRSA {
		return x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature
	}
	return x509.KeyUsageDigitalSignature
}

func checkCACert(
	t *testing.T, dir, certFile, keyFile string, caType security.KeyType,
) *x509.Certificate {
	t.Helper()
	cert, key := readCertAndKey(t, dir, certFile, keyFile)
	checkPrivateKeyType(t, key, caType)
	require.True(t, cert.IsCA)
	require.Equal(t, publicKeyAlgorithmFor(caType), cert.PublicKeyAlgorithm)
	require.Equal(t, signatureAlgorithmFor(caType), cert.SignatureAlgorithm)
	require.Equal(t,
		leafKeyUsageFor(caType)|x509.KeyUsageCertSign|x509.KeyUsageContentCommitment,
		cert.KeyUsage,
		"%s key usage: %s", certFile, security.KeyUsageToString(cert.KeyUsage))
	return cert
}

func checkLeafCert(
	t *testing.T,
	dir, certFile, keyFile string,
	ca *x509.Certificate,
	caType, leafType security.KeyType,
) {
	t.Helper()
	cert, key := readCertAndKey(t, dir, certFile, keyFile)
	checkPrivateKeyType(t, key, leafType)
	require.Equal(t, publicKeyAlgorithmFor(leafType), cert.PublicKeyAlgorithm)
	require.Equal(t, signatureAlgorithmFor(caType), cert.SignatureAlgorithm)
	require.Equal(t, leafKeyUsageFor(leafType), cert.KeyUsage,
		"%s key usage: %s", certFile, security.KeyUsageToString(cert.KeyUsage))

	roots := x509.NewCertPool()
	roots.AddCert(ca)
	_, err := cert.Verify(x509.VerifyOptions{
		Roots:     roots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	})
	require.NoError(t, err, "%s does not verify against its CA", certFile)
}
