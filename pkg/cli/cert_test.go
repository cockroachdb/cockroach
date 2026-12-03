// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cli

import (
	"crypto/rsa"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/security"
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
