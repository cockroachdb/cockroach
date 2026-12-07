// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security_test

import (
	"context"
	"crypto/fips140"
	"crypto/tls"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/certnames"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/cockroachdb/cockroach/pkg/util/envutil"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/require"
)

var (
	postQuantumGroups = []tls.CurveID{tls.X25519MLKEM768}
	// classicalGroups includes the P-curves because FIPS mode disallows X25519.
	classicalGroups = []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521}
)

const validGroupsMsg = "valid values: pqc-only, X25519MLKEM768, X25519, CurveP256, " +
	"CurveP384, CurveP521"

// resetKeyExchangeGroups restores Go's default key exchange groups when the
// test ends.
func resetKeyExchangeGroups(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, security.SetTLSKeyExchangeGroupsConfigured(nil, nil))
	})
}

// newKeyExchangeCertificateManager returns a certificate manager whose server,
// DB Console server and node client configs were built with the given
// --tls-key-exchange-groups value (none for Go's defaults). The configs are
// cached by the manager, so the process-wide value is restored before
// returning.
func newKeyExchangeCertificateManager(t *testing.T, groups ...string) *security.CertificateManager {
	t.Helper()
	require.NoError(t, security.SetTLSKeyExchangeGroupsConfigured(groups, nil))
	defer func() { require.NoError(t, security.SetTLSKeyExchangeGroupsConfigured(nil, nil)) }()

	cm, err := security.NewCertificateManager(certnames.EmbeddedCertsDir, security.CommandTLSSettings{})
	require.NoError(t, err)
	_, err = cm.GetServerTLSConfig()
	require.NoError(t, err)
	_, err = cm.GetUIServerTLSConfig()
	require.NoError(t, err)
	_, err = cm.GetNodeClientTLSConfig()
	require.NoError(t, err)
	return cm
}

// innerConfig returns the config that a server config's GetConfigForClient
// hands to every handshake.
func innerConfig(t *testing.T, getServerConfig func() (*tls.Config, error)) *tls.Config {
	t.Helper()
	outer, err := getServerConfig()
	require.NoError(t, err)
	require.NotNil(t, outer.GetConfigForClient)
	inner, err := outer.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	return inner
}

func TestTLSKeyExchangeGroupsConfig(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	for _, tc := range []struct {
		name         string
		groups       []string
		cipherSuites []string
		override     []tls.CurveID
		expGroups    []tls.CurveID
		expMin       uint16
		expErr       string
	}{
		{name: "unset", expMin: tls.VersionTLS12},
		{name: "empty", groups: []string{}, expMin: tls.VersionTLS12},
		{name: "pqc-only", groups: []string{"pqc-only"},
			expGroups: postQuantumGroups, expMin: tls.VersionTLS13},
		{name: "pqc-only upper case", groups: []string{"PQC-ONLY"},
			expGroups: postQuantumGroups, expMin: tls.VersionTLS13},
		{name: "single post-quantum group", groups: []string{"X25519MLKEM768"},
			expGroups: []tls.CurveID{tls.X25519MLKEM768}, expMin: tls.VersionTLS13},
		{name: "mixed", groups: []string{"X25519MLKEM768", "CurveP256"},
			expGroups: []tls.CurveID{tls.X25519MLKEM768, tls.CurveP256}, expMin: tls.VersionTLS12},
		{name: "case and spaces", groups: []string{"x25519mlkem768 ", " curvep256"},
			expGroups: []tls.CurveID{tls.X25519MLKEM768, tls.CurveP256}, expMin: tls.VersionTLS12},
		{name: "duplicates", groups: []string{"X25519", "X25519"},
			expGroups: []tls.CurveID{tls.X25519}, expMin: tls.VersionTLS12},
		{name: "override wins", groups: []string{"pqc-only"}, override: []tls.CurveID{tls.CurveP256},
			expGroups: []tls.CurveID{tls.CurveP256}, expMin: tls.VersionTLS13},
		{name: "pqc-only with TLS 1.3 suite", groups: []string{"pqc-only"},
			cipherSuites: []string{"TLS_AES_128_GCM_SHA256"},
			expGroups:    postQuantumGroups, expMin: tls.VersionTLS13},
		{name: "mixed with TLS 1.2 suites", groups: []string{"X25519MLKEM768", "CurveP256"},
			cipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
			expGroups:    []tls.CurveID{tls.X25519MLKEM768, tls.CurveP256}, expMin: tls.VersionTLS12},
		{name: "unknown group", groups: []string{"NotAGroup"},
			expErr: `invalid TLS key exchange group "NotAGroup"; ` + validGroupsMsg},
		{name: "MLKEM1024 is not accepted", groups: []string{"MLKEM1024"},
			expErr: `invalid TLS key exchange group "MLKEM1024"; ` + validGroupsMsg},
		{name: "empty entry", groups: []string{"X25519", ""},
			expErr: `invalid TLS key exchange group ""; ` + validGroupsMsg},
		{name: "pqc-only combined", groups: []string{"pqc-only", "X25519"},
			expErr: "pqc-only cannot be combined with other key exchange groups"},
		{name: "pqc-only combined with unknown group", groups: []string{"NotAGroup", "pqc-only"},
			expErr: "pqc-only cannot be combined with other key exchange groups"},
		{name: "pqc-only with TLS 1.2 suites", groups: []string{"pqc-only"},
			cipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
			expErr: "--tls-key-exchange-groups allows only post-quantum groups, which require TLS 1.3, " +
				"but --tls-cipher-suites lists no TLS 1.3 cipher suite"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetKeyExchangeGroups(t)
			if tc.override != nil {
				defer testutils.TestingHook(&security.CurvePreferencesOverride, tc.override)()
			}

			err := security.SetTLSKeyExchangeGroupsConfigured(tc.groups, tc.cipherSuites)
			if tc.expErr != "" {
				require.EqualError(t, err, tc.expErr)
				return
			}
			require.NoError(t, err)

			// The manager must be created after the value is set, because it
			// caches the configs it builds.
			cm, err := security.NewCertificateManager(certnames.EmbeddedCertsDir, security.CommandTLSSettings{})
			require.NoError(t, err)
			serverCfg := innerConfig(t, cm.GetServerTLSConfig)
			uiServerCfg := innerConfig(t, cm.GetUIServerTLSConfig)
			clientCfg, err := cm.GetNodeClientTLSConfig()
			require.NoError(t, err)
			uiClientCfg, err := cm.GetUIClientTLSConfig()
			require.NoError(t, err)

			for name, cfg := range map[string]*tls.Config{
				"server": serverCfg, "ui server": uiServerCfg, "node client": clientCfg,
				"ui client": uiClientCfg,
			} {
				if tc.expGroups == nil {
					require.Nil(t, cfg.CurvePreferences, name)
				} else {
					// Go ignores the order of CurvePreferences.
					require.ElementsMatch(t, tc.expGroups, cfg.CurvePreferences, name)
				}
				require.Equal(t, tc.expMin, cfg.MinVersion, name)
			}
		})
	}
}

// handshake runs a TLS handshake between serverCfg and clientCfg over a TCP
// loopback connection. It returns the server's view of the connection and both
// sides' errors. It does not use net.Pipe: after a HelloRetryRequest both peers
// write a ChangeCipherSpec record before reading, which deadlocks on a
// synchronous pipe.
func handshake(
	t *testing.T, serverCfg, clientCfg *tls.Config,
) (serverState tls.ConnectionState, clientErr, serverErr error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	type result struct {
		state tls.ConnectionState
		err   error
	}
	serverRes := make(chan result, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverRes <- result{err: err}
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(timeutil.Now().Add(time.Minute))
		srv := tls.Server(conn, serverCfg)
		err = srv.Handshake()
		serverRes <- result{state: srv.ConnectionState(), err: err}
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(timeutil.Now().Add(time.Minute))
	clientCfg = clientCfg.Clone()
	clientCfg.ServerName = "localhost"
	clientErr = tls.Client(conn, clientCfg).Handshake()

	res := <-serverRes
	return res.state, clientErr, res.err
}

// clientConfig returns a copy of cm's node client config that offers the given
// groups, or Go's default list when groups is nil.
func clientConfig(t *testing.T, cm *security.CertificateManager, groups []tls.CurveID) *tls.Config {
	t.Helper()
	cfg, err := cm.GetNodeClientTLSConfig()
	require.NoError(t, err)
	cfg = cfg.Clone()
	cfg.CurvePreferences = groups
	return cfg
}

func TestTLSKeyExchangeGroupsHandshake(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	defaultCM := newKeyExchangeCertificateManager(t)
	pqcOnlyCM := newKeyExchangeCertificateManager(t, security.PQCOnlyKeyExchangeGroups)
	defaultClient := clientConfig(t, defaultCM, nil)
	classicalClient := clientConfig(t, defaultCM, classicalGroups)

	for _, tc := range []struct {
		name string
		ui   bool
	}{
		{name: "server"},
		{name: "ui server", ui: true},
	} {
		serverCfg := func(t *testing.T, cm *security.CertificateManager) *tls.Config {
			if tc.ui {
				cfg, err := cm.GetUIServerTLSConfig()
				require.NoError(t, err)
				return cfg
			}
			cfg, err := cm.GetServerTLSConfig()
			require.NoError(t, err)
			return cfg
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Run("pqc-only server accepts default client", func(t *testing.T) {
				state, clientErr, serverErr := handshake(t, serverCfg(t, pqcOnlyCM), defaultClient)
				require.NoError(t, clientErr)
				require.NoError(t, serverErr)
				require.Equal(t, tls.X25519MLKEM768, state.CurveID)
				require.Equal(t, uint16(tls.VersionTLS13), state.Version)
			})
			t.Run("pqc-only server refuses classical client", func(t *testing.T) {
				_, clientErr, serverErr := handshake(t, serverCfg(t, pqcOnlyCM), classicalClient)
				require.ErrorContains(t, clientErr, "handshake failure")
				require.Error(t, serverErr)
			})
		})
	}

	// A pqc-only server must refuse TLS 1.2 even when RSA key transport cipher
	// suites, which need no key exchange group, are enabled.
	t.Run("TLS 1.2 RSA key transport", func(t *testing.T) {
		defer envutil.TestSetEnv(t, security.OldCipherSuitesEnabledEnv, "true")()
		defaultOldCM := newKeyExchangeCertificateManager(t)
		pqcOnlyOldCM := newKeyExchangeCertificateManager(t, security.PQCOnlyKeyExchangeGroups)
		rsaClient := clientConfig(t, defaultOldCM, nil)
		rsaClient.MaxVersion = tls.VersionTLS12
		rsaClient.CipherSuites = []uint16{tls.TLS_RSA_WITH_AES_128_GCM_SHA256}

		t.Run("pqc-only server refuses it", func(t *testing.T) {
			pqcOnlyServer, err := pqcOnlyOldCM.GetServerTLSConfig()
			require.NoError(t, err)
			_, clientErr, serverErr := handshake(t, pqcOnlyServer, rsaClient)
			require.ErrorContains(t, clientErr, "protocol version not supported")
			require.Error(t, serverErr)
		})

		// The same client succeeds against a server without the flag, which
		// shows that the refusal above comes from the flag.
		t.Run("control: default server accepts it", func(t *testing.T) {
			if fips140.Enabled() {
				skip.IgnoreLint(t, "FIPS mode disallows RSA key transport")
			}
			defaultServer, err := defaultOldCM.GetServerTLSConfig()
			require.NoError(t, err)
			state, clientErr, serverErr := handshake(t, defaultServer, rsaClient)
			require.NoError(t, clientErr)
			require.NoError(t, serverErr)
			require.Equal(t, uint16(tls.VersionTLS12), state.Version)
			require.Equal(t, tls.CurveID(0), state.CurveID)
		})
	})

	t.Run("pqc-only client connects to default server", func(t *testing.T) {
		defaultServer, err := defaultCM.GetServerTLSConfig()
		require.NoError(t, err)
		pqcOnlyClient, err := pqcOnlyCM.GetNodeClientTLSConfig()
		require.NoError(t, err)
		state, clientErr, serverErr := handshake(t, defaultServer, pqcOnlyClient)
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
		require.Equal(t, tls.X25519MLKEM768, state.CurveID)
	})

	t.Run("pqc-only client fails against classical server", func(t *testing.T) {
		classicalCM := newKeyExchangeCertificateManager(t, "X25519", "CurveP256", "CurveP384", "CurveP521")
		classicalServer, err := classicalCM.GetServerTLSConfig()
		require.NoError(t, err)
		pqcOnlyClient, err := pqcOnlyCM.GetNodeClientTLSConfig()
		require.NoError(t, err)
		_, clientErr, serverErr := handshake(t, classicalServer, pqcOnlyClient)
		require.ErrorContains(t, clientErr, "handshake failure")
		require.Error(t, serverErr)
	})
}

// TestTLSKeyExchangeGroupsServer verifies that a server started with pqc-only
// accepts default clients and refuses classical-only clients on its SQL, RPC
// and DB Console listeners.
func TestTLSKeyExchangeGroupsServer(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	for _, tc := range []struct {
		name       string
		drpcOption base.DefaultTestDRPCOption
	}{
		{name: "grpc", drpcOption: base.TestDRPCDisabled},
		{name: "drpc", drpcOption: base.TestDRPCEnabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTLSKeyExchangeGroupsServer(t, tc.drpcOption)
		})
	}
}

func testTLSKeyExchangeGroupsServer(t *testing.T, drpcOption base.DefaultTestDRPCOption) {
	// The server builds and caches its TLS configs when it starts, so the value
	// must be set first.
	resetKeyExchangeGroups(t)
	require.NoError(t, security.SetTLSKeyExchangeGroupsConfigured(
		[]string{security.PQCOnlyKeyExchangeGroups}, nil))

	ctx := context.Background()
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{DefaultDRPCOption: drpcOption})
	defer srv.Stopper().Stop(ctx)
	s := srv.SystemLayer()

	t.Run("sql", func(t *testing.T) {
		pgURL, cleanup := s.PGUrl(t, serverutils.User(username.RootUser), serverutils.ClientCerts(true))
		defer cleanup()
		connect := func(groups []tls.CurveID) (*pgx.Conn, error) {
			cfg, err := pgx.ParseConfig(pgURL.String())
			require.NoError(t, err)
			tlsConfigs := []*tls.Config{cfg.TLSConfig}
			for _, fb := range cfg.Fallbacks {
				tlsConfigs = append(tlsConfigs, fb.TLSConfig)
			}
			for _, c := range tlsConfigs {
				if c != nil {
					c.CurvePreferences = groups
				}
			}
			return pgx.ConnectConfig(ctx, cfg)
		}

		conn, err := connect(nil)
		require.NoError(t, err)
		defer func() { require.NoError(t, conn.Close(ctx)) }()
		tlsConn, ok := conn.PgConn().Conn().(*tls.Conn)
		require.True(t, ok, "expected a TLS connection, got %T", conn.PgConn().Conn())
		require.Equal(t, tls.X25519MLKEM768, tlsConn.ConnectionState().CurveID)

		_, err = connect(classicalGroups)
		require.ErrorContains(t, err, "handshake failure")
	})

	t.Run("rpc", func(t *testing.T) {
		// The node's own client config, which is also pqc-only.
		_, err := s.RPCClientConnE(username.RootUserName())
		require.NoError(t, err)

		cfg, err := s.RPCContext().GetClientTLSConfig()
		require.NoError(t, err)
		cfg = cfg.Clone()
		cfg.CurvePreferences = classicalGroups
		cfg.ServerName = "localhost"
		conn, err := tls.Dial("tcp", s.RPCAddr(), cfg)
		if err == nil {
			_ = conn.Close()
		}
		require.ErrorContains(t, err, "handshake failure")
	})

	t.Run("db console", func(t *testing.T) {
		get := func(groups []tls.CurveID) (*http.Response, error) {
			httpClient, transport, err := s.GetUnauthenticatedHTTPClientWithTransport()
			require.NoError(t, err)
			defer httpClient.CloseIdleConnections()
			transport.DisableKeepAlives = true
			transport.TLSClientConfig.CurvePreferences = groups
			return httpClient.Get(s.AdminURL().String() + "/_status/vars")
		}

		resp, err := get(nil)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NotNil(t, resp.TLS)
		require.Equal(t, tls.X25519MLKEM768, resp.TLS.CurveID)

		_, err = get(classicalGroups)
		require.ErrorContains(t, err, "tls: handshake failure")
	})
}
