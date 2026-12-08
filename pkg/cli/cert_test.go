// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cli

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/securityassets"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/stretchr/testify/require"
)

func Example_cert() {
	c := NewCLITest(TestCLIParams{})
	defer c.Cleanup()

	c.RunWithCAArgs([]string{"cert", "create-client", "foo"})
	c.RunWithCAArgs([]string{"cert", "create-client", "Ομηρος"})
	c.RunWithCAArgs([]string{"cert", "create-client", "0foo"})
	c.RunWithCAArgs([]string{"cert", "create-client", "foo-1", "--tenant-scope", "1"})
	c.RunWithCAArgs([]string{"cert", "create-client", "foo-tenant2", "--tenant-name-scope", "tenant2"})
	c.RunWithCAArgs([]string{"cert", "create-client", "foo-1-tenant2", "--tenant-scope", "1", "--tenant-name-scope", "tenant2"})
	c.RunWithCAArgs([]string{"cert", "create-client", ",foo"})
	c.RunWithCAArgs([]string{"cert", "create-client", "--disable-username-validation", ",foo"})

	// Output:
	// cert create-client foo
	// cert create-client Ομηρος
	// cert create-client 0foo
	// cert create-client foo-1 --tenant-scope 1
	// cert create-client foo-tenant2 --tenant-name-scope tenant2
	// cert create-client foo-1-tenant2 --tenant-scope 1 --tenant-name-scope tenant2
	// cert create-client ,foo
	// ERROR: failed to generate client certificate and key: username is invalid
	// HINT: Usernames are case insensitive, must start with a letter, digit or underscore, may contain letters, digits, dashes, periods, or underscores, and must not exceed 63 characters.
	// cert create-client --disable-username-validation ,foo
	// warning: the specified identity ",foo" is not a valid SQL username.
	// Before it can be used to log in, an identity map rule will need to be set on the server.
}

// TestCertDefaultKeySize checks the RSA key size `cockroach cert` uses when
// --key-size is not given.
func TestCertDefaultKeySize(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	certsDir := t.TempDir()
	caKeyPath := filepath.Join(certsDir, "ca.key")
	TestingReset()
	defer initCLIDefaults()
	require.NoError(t, Run([]string{
		"cert", "create-ca", "--certs-dir=" + certsDir, "--ca-key=" + caKeyPath,
	}))

	contents, err := os.ReadFile(caKeyPath)
	require.NoError(t, err)
	key, err := security.PEMToPrivateKey(contents)
	require.NoError(t, err)
	rsaKey, ok := key.(*rsa.PrivateKey)
	require.True(t, ok, "expected an RSA key, got %T", key)
	require.Equal(t, 3072, rsaKey.N.BitLen())
}

// TestCertKeyType checks the --key-type flag of the `cockroach cert` and
// `cockroach mt cert` commands.
func TestCertKeyType(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	defer initCLIDefaults()
	// The tenant commands find their CA certificate through the security asset
	// loader, so it must read the files this test writes rather than the
	// embedded test certificates.
	securityassets.ResetLoader()
	defer ResetTest()

	run := func(args ...string) error {
		TestingReset()
		return Run(args)
	}
	readKey := func(path string) crypto.PrivateKey {
		contents, err := os.ReadFile(path)
		require.NoError(t, err)
		key, err := security.PEMToPrivateKey(contents)
		require.NoError(t, err)
		return key
	}
	requireP384 := func(key crypto.PrivateKey) {
		ecKey, ok := key.(*ecdsa.PrivateKey)
		require.True(t, ok, "expected an ECDSA key, got %T", key)
		require.Equal(t, elliptic.P384(), ecKey.Curve)
	}

	certsDir := t.TempDir()
	certsDirFlag := "--certs-dir=" + certsDir
	caKeyFlag := "--ca-key=" + filepath.Join(certsDir, "ca.key")
	tenantCAKeyFlag := "--ca-key=" + filepath.Join(certsDir, "tenant-ca.key")
	const ecdsaFlag = "--key-type=ecdsa-p384"

	require.NoError(t, run("cert", "create-ca", certsDirFlag, caKeyFlag, ecdsaFlag))
	require.NoError(t, run("cert", "create-node", "localhost", certsDirFlag, caKeyFlag, ecdsaFlag))
	require.NoError(t, run("cert", "create-client", "root", certsDirFlag, caKeyFlag, ecdsaFlag,
		"--also-generate-pkcs8-key"))
	require.NoError(t, run("cert", "create-client-ca", certsDirFlag,
		"--ca-key="+filepath.Join(certsDir, "ca-client.key"), ecdsaFlag))
	require.NoError(t, run("mt", "cert", "create-tenant-client-ca", certsDirFlag, tenantCAKeyFlag,
		ecdsaFlag))
	require.NoError(t, run("mt", "cert", "create-tenant-client", "10", certsDirFlag, tenantCAKeyFlag,
		ecdsaFlag))
	for _, name := range []string{
		"ca.key", "node.key", "client.root.key", "ca-client.key", "tenant-ca.key",
		"client-tenant.10.key",
	} {
		requireP384(readKey(filepath.Join(certsDir, name)))
	}
	pkcs8, err := os.ReadFile(filepath.Join(certsDir, "client.root.key.pk8"))
	require.NoError(t, err)
	pkcs8Key, err := x509.ParsePKCS8PrivateKey(pkcs8)
	require.NoError(t, err)
	requireP384(pkcs8Key)

	// --key-size only applies to RSA keys.
	require.NoError(t, run("cert", "create-node", "localhost", certsDirFlag, caKeyFlag, ecdsaFlag,
		"--key-size=4096", "--overwrite"))
	requireP384(readKey(filepath.Join(certsDir, "node.key")))

	// A later command without --key-type gets the default.
	otherDir := t.TempDir()
	otherCAKey := filepath.Join(otherDir, "ca.key")
	require.NoError(t, run("cert", "create-ca", "--certs-dir="+otherDir, "--ca-key="+otherCAKey))
	rsaKey, ok := readKey(otherCAKey).(*rsa.PrivateKey)
	require.True(t, ok, "expected an RSA key")
	require.Equal(t, 3072, rsaKey.N.BitLen())

	require.ErrorContains(t,
		run("cert", "create-ca", "--certs-dir="+t.TempDir(), caKeyFlag, "--key-type=dsa"),
		`unknown key type "dsa"; valid values: rsa, ecdsa-p384`)

	// Tenant signing keys are always Ed25519.
	require.ErrorContains(t,
		run("mt", "cert", "create-tenant-signing", "10", certsDirFlag, ecdsaFlag),
		"unknown flag: --key-type")
}
