// Copyright 2014 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security_test

import (
	"context"
	"crypto/fips140"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/security/certnames"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/server"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/cockroachdb/cockroach/pkg/util/envutil"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/metric"
	"github.com/cockroachdb/cockroach/pkg/util/syncutil"
	"github.com/jackc/pgx/v4"
	"github.com/stretchr/testify/require"
)

func TestLoadTLSConfig(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cm, err := security.NewCertificateManager(certnames.EmbeddedCertsDir, security.CommandTLSSettings{})
	require.NoError(t, err)
	// We check that the UI Server tls.Config doesn't include the old cipher suites by default.
	config, err := cm.GetUIServerTLSConfig()
	require.NoError(t, err)
	clientConfig, err := config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.NotNil(t, config.GetConfigForClient)
	require.NotNil(t, clientConfig)
	require.Equal(t, security.RecommendedCipherSuites(), clientConfig.CipherSuites)
	// The UI server config enforces the cipher-suite allowlist during the
	// handshake via VerifyConnection.
	require.NotNil(t, clientConfig.VerifyConnection)

	// Next we check that the Server tls.Config is correctly generated.
	config, err = cm.GetServerTLSConfig()
	require.NoError(t, err)
	require.NotNil(t, config.GetConfigForClient)

	clientConfig, err = config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.NotNil(t, clientConfig)
	require.Equal(t, security.RecommendedCipherSuites(), clientConfig.CipherSuites)
	if len(clientConfig.Certificates) != 1 {
		t.Fatalf("clientConfig.Certificates should have 1 cert; found %d", len(clientConfig.Certificates))
	}
	cert := clientConfig.Certificates[0]
	asn1Data := cert.Certificate[0] // TODO Check len()

	x509Cert, err := x509.ParseCertificate(asn1Data)
	if err != nil {
		t.Fatalf("Couldn't parse test cert: %v", err)
	}

	if err = verifyX509Cert(x509Cert, "localhost", clientConfig.RootCAs); err != nil {
		t.Errorf("Couldn't verify test cert against server CA: %v", err)
	}

	if err = verifyX509Cert(x509Cert, "localhost", clientConfig.ClientCAs); err != nil {
		t.Errorf("Couldn't verify test cert against client CA: %v", err)
	}

	if err = verifyX509Cert(x509Cert, "google.com", clientConfig.RootCAs); err == nil {
		t.Errorf("Verified test cert for wrong hostname")
	}
}

func TestLoadTLSConfigWithOldCipherSuites(t *testing.T) {
	defer leaktest.AfterTest(t)()
	reset := envutil.TestSetEnv(t, security.OldCipherSuitesEnabledEnv, "true")
	defer reset()

	cm, err := security.NewCertificateManager(certnames.EmbeddedCertsDir, security.CommandTLSSettings{})
	require.NoError(t, err)

	recommendedAndOldCipherSuites := append(
		security.RecommendedCipherSuites(),
		security.OldCipherSuites()...,
	)

	// We check that the UI Server tls.Config now includes the old cipher suites after the existing cipher suites.
	config, err := cm.GetUIServerTLSConfig()
	require.NoError(t, err)
	clientConfig, err := config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.NotNil(t, clientConfig)
	require.Equal(t, recommendedAndOldCipherSuites, clientConfig.CipherSuites)

	// We check that the Server tls.Config now includes the old cipher suites after the existing cipher suites.
	config, err = cm.GetServerTLSConfig()
	require.NoError(t, err)
	require.NotNil(t, config.GetConfigForClient)
	clientConfig, err = config.GetConfigForClient(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	require.NotNil(t, clientConfig)
	require.Equal(t, recommendedAndOldCipherSuites, clientConfig.CipherSuites)
}

func verifyX509Cert(cert *x509.Certificate, dnsName string, roots *x509.CertPool) error {
	verifyOptions := x509.VerifyOptions{
		DNSName: dnsName,
		Roots:   roots,
		KeyUsages: []x509.ExtKeyUsage{
			x509.ExtKeyUsageServerAuth,
			x509.ExtKeyUsageClientAuth,
		},
	}
	_, err := cert.Verify(verifyOptions)
	return err
}

// TestVerifyTLSCipherAllowed exercises the state-based cipher check used by the
// UI server config's VerifyConnection callback, independent of an actual
// handshake.
func TestVerifyTLSCipherAllowed(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	// With no allowlist configured the check is a no-op.
	require.NoError(t, security.SetTLSCipherSuitesConfigured(nil))
	require.NoError(t, security.VerifyTLSCipherAllowed(
		tls.ConnectionState{CipherSuite: tls.TLS_AES_128_GCM_SHA256}))

	require.NoError(t, security.SetTLSCipherSuitesConfigured([]string{"TLS_AES_128_GCM_SHA256"}))
	defer func() { require.NoError(t, security.SetTLSCipherSuitesConfigured(nil)) }()

	// An allowed cipher passes.
	require.NoError(t, security.VerifyTLSCipherAllowed(
		tls.ConnectionState{CipherSuite: tls.TLS_AES_128_GCM_SHA256}))

	// A known but disallowed cipher is rejected.
	err := security.VerifyTLSCipherAllowed(
		tls.ConnectionState{CipherSuite: tls.TLS_AES_256_GCM_SHA384})
	require.Error(t, err)
	require.Regexp(t, "^presented cipher [^ ]+ not in allowed cipher suite list$", err.Error())

	// An unimplemented cipher id is rejected.
	err = security.VerifyTLSCipherAllowed(tls.ConnectionState{CipherSuite: 0xffff})
	require.Error(t, err)
}

func TestTLSCipherRestrict(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	tests := []struct {
		name      string
		ciphers   []string
		wantErr   bool
		httpsErr  []string
		sqlErr    string
		rpcErr    string
		cipherErr string
	}{
		{name: "no cipher set", ciphers: []string{}, wantErr: false},
		{name: "valid ciphers", ciphers: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"},
			wantErr: false},
		{name: "invalid ciphers", ciphers: []string{"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256"}, wantErr: true,
			// The client-visible error when the server aborts the handshake
			// (VerifyConnection rejects the cipher) varies with timing: it may
			// read the bad_certificate alert, or hit a broken pipe / reset / EOF
			// while still writing its handshake flight.
			httpsErr:  []string{"remote error: tls: bad certificate", "broken pipe", "\": EOF", "connect: connection refused", "read: connection reset by peer", "http: server closed idle connection"},
			sqlErr:    "^failed to connect to `host=127\\.0\\.0\\.1 user=root database=`: server error \\(ERROR: cannot use SSL\\/TLS with the requested ciphers: presented cipher [^ ]+ not in allowed cipher suite list \\(SQLSTATE 08004\\)\\)$",
			rpcErr:    "initial connection heartbeat failed:",
			cipherErr: "^presented cipher [^ ]+ not in allowed cipher suite list$"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// since the listener does not return rpc/sql/http connection errors, we
			// need separate hooks to obtain and validate them. The SQL and RPC
			// paths call TLSCipherRestrict directly; the HTTP path enforces the
			// allowlist via the UI config's VerifyConnection callback, which
			// routes through VerifyTLSCipherAllowed.
			type cipherErrContainer struct {
				syncutil.Mutex
				err error
			}

			cipherErrC := &cipherErrContainer{}
			cipherRestrictFn := security.TLSCipherRestrict
			defer testutils.TestingHook(&security.TLSCipherRestrict, func(conn net.Conn) (err net.Error) {
				err = cipherRestrictFn(conn)
				cipherErrC.Lock()
				cipherErrC.err = err
				cipherErrC.Unlock()
				return err
			})()

			verifyErrC := &cipherErrContainer{}
			verifyFn := security.VerifyTLSCipherAllowed
			defer testutils.TestingHook(&security.VerifyTLSCipherAllowed, func(cs tls.ConnectionState) error {
				err := verifyFn(cs)
				verifyErrC.Lock()
				verifyErrC.err = err
				verifyErrC.Unlock()
				return err
			})()
			ctx := context.Background()

			s := serverutils.StartServerOnly(t, base.TestServerArgs{})
			defer s.Stopper().Stop(ctx)

			// set the custom test ciphers
			err := security.SetTLSCipherSuitesConfigured(tt.ciphers)
			require.NoError(t, err)

			// Reset at end of subtest, to avoid global state pollution.
			defer func() {
				_ = security.SetTLSCipherSuitesConfigured([]string{})
			}()

			// Each listener counts the handshakes the allowlist accepts and none
			// that it rejects.
			totalsBeforeClients := tlsHandshakeTotals(t, s)
			defer func() {
				totalsAfterClients := tlsHandshakeTotals(t, s)
				for name, before := range totalsBeforeClients {
					if tt.wantErr {
						require.Equal(t, before, totalsAfterClients[name], name)
					} else {
						require.Greater(t, totalsAfterClients[name], before, name)
					}
				}
			}()

			// setup for db console tests
			httpClient, transport, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
			require.NoError(t, err)
			const httpTimeout = "Client.Timeout exceeded while awaiting headers"
			transport.TLSClientConfig.MinVersion = tls.VersionTLS13
			defer httpClient.CloseIdleConnections()

			urlsToTest := []string{"/_status/vars", "/index.html", "/"}
			adminURLHTTPS := s.AdminURL().String()
			adminURLHTTP := strings.Replace(adminURLHTTPS, "https", "http", 1)

			// Reset the error containers before each test
			cipherErrC.Lock()
			cipherErrC.err = nil
			cipherErrC.Unlock()
			verifyErrC.Lock()
			verifyErrC.err = nil
			verifyErrC.Unlock()

			// test db console tls access for cipher restriction.
			for _, u := range urlsToTest {
				for _, client := range []http.Client{httpClient} {
					var wg sync.WaitGroup
					wg.Add(1)
					var body []byte
					go func() {
						defer wg.Done()
						var resp *http.Response
						resp, err = client.Get(adminURLHTTP + u)
						if resp != nil && resp.Body != nil {
							defer resp.Body.Close()
							body, err = io.ReadAll(resp.Body)
						}
					}()
					wg.Wait()
					if (err == nil) == tt.wantErr {
						if !(err != nil && strings.Contains(err.Error(), httpTimeout)) {
							t.Fatalf("expected wantError=%t, got err=%v, resp=%v", tt.wantErr, err, string(body))
						}
					}
					if tt.wantErr {
						var errMatch bool
						for idx := range tt.httpsErr {
							errMatch = errMatch || strings.Contains(err.Error(), tt.httpsErr[idx])
						}
						if !errMatch {
							t.Fatalf("the provided error %s does not match any of the expected errors: %v", err.Error(), strings.Join(tt.httpsErr, ", "))
						}
						verifyErrC.Lock()
						errVal := verifyErrC.err
						verifyErrC.Unlock()
						require.NotNil(t, errVal)
						require.Regexp(t, tt.cipherErr, errVal.Error())
					}
				}
			}

			// test pgx connection for root user with cert auth
			pgURL, cleanup := s.PGUrl(t, serverutils.User(username.RootUser), serverutils.ClientCerts(true))
			defer cleanup()
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err = pgx.Connect(ctx, pgURL.String())
			}()
			wg.Wait()

			if (err == nil) == tt.wantErr {
				t.Fatalf("expected wantError=%t, got err=%v", tt.wantErr, err)
			}
			if err != nil {
				cipherErrC.Lock()
				errVal := cipherErrC.err
				cipherErrC.Unlock()
				require.Regexp(t, tt.cipherErr, errVal.Error())
				require.Regexp(t, tt.sqlErr, err.Error())
			}

			// test rpc connection for root user.
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err = s.RPCClientConnE(username.RootUserName())
			}()
			wg.Wait()
			if (err == nil) == tt.wantErr {
				t.Fatalf("expected wantError=%t, got err=%v", tt.wantErr, err)
			}
			if err != nil {
				cipherErrC.Lock()
				errVal := cipherErrC.err
				cipherErrC.Unlock()
				require.Regexp(t, tt.cipherErr, errVal.Error())
				require.Contains(t, err.Error(), tt.rpcErr)
			}
		})
	}
}

// blockingConn wraps a net.Conn and pauses on its first Read until release is
// closed, closing readStarted to announce that first read. The TLS server
// handshake reads the ClientHello before doing anything else, so pausing the
// first read lets a test hold a handshake at a controllable point.
type blockingConn struct {
	net.Conn
	readStarted chan struct{}
	release     chan struct{}
	once        sync.Once
}

func (c *blockingConn) Read(b []byte) (int, error) {
	c.once.Do(func() { close(c.readStarted) })
	<-c.release
	return 0, io.EOF
}

// newBlockingTLSServerConn returns a TLS server connection whose handshake
// pauses on its first read until the returned blockingConn's release channel is
// closed, along with the blockingConn used to control it.
func newBlockingTLSServerConn(t *testing.T, cfg *tls.Config) (*tls.Conn, *blockingConn) {
	t.Helper()
	srv, clt := net.Pipe()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = clt.Close()
	})
	bc := &blockingConn{
		Conn:        srv,
		readStarted: make(chan struct{}),
		release:     make(chan struct{}),
	}
	return tls.Server(bc, cfg), bc
}

// TestTLSCipherRestrictDoesNotSerializeHandshakes is a regression test for a
// lock convoy in TLSCipherRestrict. When a cipher-suite allowlist is
// configured, TLSCipherRestrict runs a TLS handshake to inspect the negotiated
// cipher. It previously held a process-global lock across that blocking
// handshake, so a single stalled handshake (e.g. a client that never finishes
// the handshake on a degraded network) blocked all new TLS connections on the
// node. This test verifies that a fast handshake is not serialized behind a
// stalled one.
func TestTLSCipherRestrictDoesNotSerializeHandshakes(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	// Configure an allowlist so that TLSCipherRestrict takes the handshake path.
	require.NoError(t, security.SetTLSCipherSuitesConfigured(
		[]string{"TLS_AES_128_GCM_SHA256"}))
	defer func() {
		require.NoError(t, security.SetTLSCipherSuitesConfigured([]string{}))
	}()

	cm, err := security.NewCertificateManager(
		certnames.EmbeddedCertsDir, security.CommandTLSSettings{})
	require.NoError(t, err)
	serverCfg, err := cm.GetServerTLSConfig()
	require.NoError(t, err)

	// The stalled connection blocks forever in its handshake. In the buggy code
	// it holds the global cipher-restrict lock for the entire stall.
	stalledConn, stalled := newBlockingTLSServerConn(t, serverCfg)
	stalledDone := make(chan struct{})
	go func() {
		defer close(stalledDone)
		_ = security.TLSCipherRestrict(stalledConn)
	}()
	// Wait until the stalled handshake has actually started reading. At this
	// point the buggy implementation is holding the lock.
	<-stalled.readStarted

	// The fast connection's handshake fails immediately (its first read returns
	// EOF), so the only thing that could delay TLSCipherRestrict here is
	// contention on the global lock held by the stalled connection.
	fastConn, fast := newBlockingTLSServerConn(t, serverCfg)
	close(fast.release)
	fastDone := make(chan struct{})
	go func() {
		defer close(fastDone)
		_ = security.TLSCipherRestrict(fastConn)
	}()

	select {
	case <-fastDone:
		// TLSCipherRestrict completed while another handshake was stalled.
	case <-time.After(30 * time.Second):
		t.Fatal("TLSCipherRestrict blocked behind a stalled handshake; the " +
			"cipher-restrict lock is held across the handshake")
	}

	// Unblock the stalled handshake so its goroutine exits and leaktest passes.
	close(stalled.release)
	<-stalledDone
}

// TestPostQuantumTLSIntegration tests complete integration of post-quantum
// TLS in CockroachDB server configuration across all connection types.
// PQC is supported by Go 1.24+ via the X25519MLKEM768 curve.
// There is no need to make explicit TLS changes to support PQC as
// it's natively supported by golang.
// The test runs with both DRPC enabled and disabled to ensure PQC key
// exchange works regardless of the RPC transport.
func TestPostQuantumTLSIntegration(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	if fips140.Enabled() {
		skip.IgnoreLint(t, "ML-KEM (X25519MLKEM768) is not FIPS-approved in go 1.25")
	}

	for _, drpcOption := range []base.DefaultTestDRPCOption{
		base.TestDRPCDisabled,
		base.TestDRPCEnabled,
	} {
		t.Run(fmt.Sprintf("DRPC_%s", drpcOption), func(t *testing.T) {
			testPostQuantumTLSIntegration(t, drpcOption)
		})
	}
}

func testPostQuantumTLSIntegration(t *testing.T, drpcOption base.DefaultTestDRPCOption) {
	type connectionInfo struct {
		connType string
		state    tls.ConnectionState
	}

	// Capture TLS connection details via the TLSCipherRestrict hook.
	// We reuse this existing hook rather than adding a new dedicated inspection hook
	// to keep the implementation simple. This is primarily necessary for RPC connections,
	// as HTTP and SQL connections already expose TLS state through their respective APIs
	// (resp.TLS and pgConn.Conn()). Note: this hook is being used here for TLS curve
	// validation (X25519MLKEM768), not for cipher suite enforcement.
	var connections []connectionInfo
	var connMutex syncutil.Mutex
	tlsInspectionHook := security.TLSCipherRestrict
	defer testutils.TestingHook(&security.TLSCipherRestrict, func(conn net.Conn) (err net.Error) {
		if tlsConn, ok := conn.(*tls.Conn); ok {
			if !tlsConn.ConnectionState().HandshakeComplete {
				_ = tlsConn.Handshake()
			}
			state := tlsConn.ConnectionState()

			connMutex.Lock()
			connections = append(connections, connectionInfo{
				connType: "captured",
				state:    state,
			})
			connMutex.Unlock()
		}
		return tlsInspectionHook(conn)
	})()

	ctx := context.Background()
	s := serverutils.StartServerOnly(t, base.TestServerArgs{
		DefaultDRPCOption: drpcOption,
	})
	defer s.Stopper().Stop(ctx)

	// Test HTTP/Admin UI connections
	t.Run("HTTP_Connection", func(t *testing.T) {
		httpClient, _, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
		require.NoError(t, err)
		defer httpClient.CloseIdleConnections()

		var connState tls.ConnectionState
		resp, err := httpClient.Get(s.AdminURL().String() + "/_status/vars")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		if resp.TLS != nil {
			connState = *resp.TLS
		}

		validateConnection(t, connState, "HTTP")
	})

	// Test PostgreSQL connections
	t.Run("SQL_Connection", func(t *testing.T) {
		pgURL, cleanup := s.PGUrl(t, serverutils.User(username.RootUser), serverutils.ClientCerts(true))
		defer cleanup()

		conn, err := pgx.Connect(ctx, pgURL.String())
		require.NoError(t, err)
		defer func() { _ = conn.Close(ctx) }()

		var result int
		err = conn.QueryRow(ctx, "SELECT 1").Scan(&result)
		require.NoError(t, err)
		require.Equal(t, 1, result)

		var connState tls.ConnectionState
		if pgConn := conn.PgConn(); pgConn != nil {
			if tlsConn, ok := pgConn.Conn().(*tls.Conn); ok {
				connState = tlsConn.ConnectionState()
			}
		}

		validateConnection(t, connState, "SQL")
	})

	// Test RPC connections. Snapshot captured connections before making the
	// RPC call so we only inspect connections established by our call, not
	// background heartbeats or internal RPCs.
	t.Run("RPC_Connection", func(t *testing.T) {
		connMutex.Lock()
		baselineCount := len(connections)
		connMutex.Unlock()

		_, err := s.RPCClientConnE(username.RootUserName())
		require.NoError(t, err)

		connMutex.Lock()
		newConns := connections[baselineCount:]
		connMutex.Unlock()

		require.NotEmpty(t, newConns, "Should have captured new RPC connection states")
		validateConnection(t, newConns[0].state, "RPC")
	})
}

// validateConnection checks if the TLS connection matches expected PQC configuration
func validateConnection(t *testing.T, state tls.ConnectionState, connType string) {
	require.True(t, state.HandshakeComplete, "%s: TLS handshake should be complete", connType)

	require.GreaterOrEqual(t, state.Version, uint16(tls.VersionTLS13),
		"%s: Expected TLS 1.3 or higher when PQC enabled", connType)

	// Verify cipher suite is appropriate for TLS version
	validTLS13Ciphers := []uint16{
		tls.TLS_AES_128_GCM_SHA256,
		tls.TLS_AES_256_GCM_SHA384,
		tls.TLS_CHACHA20_POLY1305_SHA256,
	}
	require.Contains(t, validTLS13Ciphers, state.CipherSuite,
		"%s: Should use valid TLS 1.3 cipher suite", connType)

	require.Equal(t, state.CurveID, tls.X25519MLKEM768)
}

// TestMLKEMCompatibility tests compatibility between ML-KEM and classical clients
func TestMLKEMCompatibility(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	if fips140.Enabled() {
		skip.IgnoreLint(t, "ML-KEM (X25519MLKEM768) is not FIPS-approved in go 1.25")
	}

	ctx := context.Background()
	s := serverutils.StartServerOnly(t, base.TestServerArgs{})
	defer s.Stopper().Stop(ctx)

	t.Run("ClassicalClientToMLKEMServer", func(t *testing.T) {
		// Test that classical clients can still connect to ML-KEM enabled server
		httpClient, transport, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
		require.NoError(t, err)
		defer httpClient.CloseIdleConnections()

		// Force classical key exchange only
		transport.TLSClientConfig.CurvePreferences = []tls.CurveID{
			tls.X25519,
			tls.CurveP256,
			tls.CurveP384,
		}
		transport.TLSClientConfig.MinVersion = tls.VersionTLS13

		resp, err := httpClient.Get(s.AdminURL().String() + "/_status/vars")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NotNil(t, resp.TLS)
		require.Equal(t, tls.X25519, resp.TLS.CurveID,
			"Classical client should negotiate X25519, not ML-KEM")
	})

	t.Run("MLKEMClientToMLKEMServer", func(t *testing.T) {
		// Test that ML-KEM clients can connect to ML-KEM enabled server
		httpClient, transport, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
		require.NoError(t, err)
		defer httpClient.CloseIdleConnections()

		// Prefer ML-KEM with classical fallback
		transport.TLSClientConfig.CurvePreferences = []tls.CurveID{
			tls.X25519MLKEM768,
		}
		transport.TLSClientConfig.MinVersion = tls.VersionTLS13

		resp, err := httpClient.Get(s.AdminURL().String() + "/_status/vars")
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NotNil(t, resp.TLS)
		require.Equal(t, tls.X25519MLKEM768, resp.TLS.CurveID,
			"ML-KEM client should negotiate X25519MLKEM768")
	})
}

// TestServerCurveNegotiation tests that a server constrained to specific TLS
// curves correctly negotiates those curves with clients. This validates that
// CurvePreferencesOverride works and that curve negotiation behaves as expected
// when the server is pinned (e.g. in a FIPS-like configuration).
func TestServerCurveNegotiation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	tests := []struct {
		name            string
		serverCurves    []tls.CurveID
		clientCurves    []tls.CurveID
		expectedCurveID tls.CurveID
	}{
		{
			name:            "P256ServerWithMLKEMClient",
			serverCurves:    []tls.CurveID{tls.CurveP256},
			clientCurves:    []tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256},
			expectedCurveID: tls.CurveP256,
		},
		{
			name:            "P256ServerWithP256Client",
			serverCurves:    []tls.CurveID{tls.CurveP256},
			clientCurves:    []tls.CurveID{tls.CurveP256, tls.CurveP384},
			expectedCurveID: tls.CurveP256,
		},
		{
			name:            "X25519ServerWithMLKEMClient",
			serverCurves:    []tls.CurveID{tls.X25519},
			clientCurves:    []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			expectedCurveID: tls.X25519,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Pin the server's curve preferences before starting the server so
			// the cached TLS config picks up the override.
			defer testutils.TestingHook(
				&security.CurvePreferencesOverride, tt.serverCurves,
			)()

			ctx := context.Background()
			s := serverutils.StartServerOnly(t, base.TestServerArgs{})
			defer s.Stopper().Stop(ctx)

			httpClient, transport, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
			require.NoError(t, err)
			defer httpClient.CloseIdleConnections()

			transport.TLSClientConfig.CurvePreferences = tt.clientCurves
			transport.TLSClientConfig.MinVersion = tls.VersionTLS13

			resp, err := httpClient.Get(s.AdminURL().String() + "/_status/vars")
			require.NoError(t, err)
			defer resp.Body.Close()

			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.NotNil(t, resp.TLS)
			require.Equal(t, tt.expectedCurveID, resp.TLS.CurveID)
		})
	}

	// Test that a connection fails when the client and server have no
	// overlapping curves.
	t.Run("NoCommonCurves", func(t *testing.T) {
		defer testutils.TestingHook(
			&security.CurvePreferencesOverride,
			[]tls.CurveID{tls.CurveP256},
		)()

		ctx := context.Background()
		s := serverutils.StartServerOnly(t, base.TestServerArgs{})
		defer s.Stopper().Stop(ctx)

		httpClient, transport, err := s.ApplicationLayer().GetUnauthenticatedHTTPClientWithTransport()
		require.NoError(t, err)
		defer httpClient.CloseIdleConnections()

		transport.TLSClientConfig.CurvePreferences = []tls.CurveID{
			tls.X25519MLKEM768,
			tls.X25519,
		}
		transport.TLSClientConfig.MinVersion = tls.VersionTLS13

		_, err = httpClient.Get(s.AdminURL().String() + "/_status/vars")
		require.ErrorContains(t, err, "tls: handshake failure",
			"expected TLS handshake failure when client and server have no common curves")
	})
}

// Names of the inbound TLS handshake counters, one per listener.
const (
	sqlHandshakesMetric  = "security.tls.handshakes.sql"
	rpcHandshakesMetric  = "security.tls.handshakes.rpc"
	httpHandshakesMetric = "security.tls.handshakes.http"
)

var handshakeMetricNames = []string{sqlHandshakesMetric, rpcHandshakesMetric, httpHandshakesMetric}

// tlsHandshakeCounters returns the inbound TLS handshake counters registered
// in the storage layer's application registry, keyed by metric name.
func tlsHandshakeCounters(
	t *testing.T, s serverutils.TestServerInterface,
) map[string]*metric.CounterVec {
	counters := make(map[string]*metric.CounterVec)
	s.StorageLayer().MetricsRecorder().AppRegistry().Each(func(name string, val any) {
		if cv, ok := val.(*metric.CounterVec); ok && slices.Contains(handshakeMetricNames, name) {
			counters[name] = cv
		}
	})
	for _, name := range handshakeMetricNames {
		require.Contains(t, counters, name)
	}
	return counters
}

// tlsHandshakeTotals returns, for each inbound TLS handshake counter, its sum
// over all labels and over the storage and application layers. The listeners
// that the application layer's clients dial may belong to either layer: with a
// shared-process virtual cluster, for example, the storage layer terminates SQL
// and HTTP connections but the virtual cluster's own RPC server terminates RPC
// connections.
func tlsHandshakeTotals(t *testing.T, s serverutils.TestServerInterface) map[string]float64 {
	totals := make(map[string]float64)
	seen := make(map[*metric.CounterVec]bool)
	for _, reg := range []*metric.Registry{
		s.StorageLayer().MetricsRecorder().AppRegistry(),
		s.ApplicationLayer().SQLServerInternal().(*server.SQLServer).MetricsRegistry(),
	} {
		reg.Each(func(name string, val any) {
			cv, ok := val.(*metric.CounterVec)
			if !ok || !slices.Contains(handshakeMetricNames, name) || seen[cv] {
				return
			}
			seen[cv] = true
			totals[name] += totalHandshakes(cv)
		})
	}
	for _, name := range handshakeMetricNames {
		require.Contains(t, totals, name)
	}
	return totals
}

// totalHandshakes sums cv over all its label combinations.
func totalHandshakes(cv *metric.CounterVec) (total float64) {
	for _, m := range cv.ToPrometheusMetrics() {
		total += m.Counter.GetValue()
	}
	return total
}

func handshakeLabels(group tls.CurveID, version uint16) map[string]string {
	return map[string]string{
		security.LabelTLSKeyExchangeGroup: security.TLSKeyExchangeGroupName(group),
		security.LabelTLSVersion:          tls.VersionName(version),
	}
}

// TestTLSHandshakeKeyExchangeMetrics verifies that the SQL, RPC and HTTP
// listeners count each completed handshake under the key exchange group and
// TLS version it negotiated.
func TestTLSHandshakeKeyExchangeMetrics(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	if fips140.Enabled() {
		skip.IgnoreLint(t, "ML-KEM (X25519MLKEM768) is not FIPS-approved")
	}

	for _, tc := range []struct {
		name       string
		drpcOption base.DefaultTestDRPCOption
	}{
		{name: "grpc", drpcOption: base.TestDRPCDisabled},
		{name: "drpc", drpcOption: base.TestDRPCEnabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTLSHandshakeKeyExchangeMetrics(t, tc.drpcOption)
		})
	}
}

func testTLSHandshakeKeyExchangeMetrics(t *testing.T, drpcOption base.DefaultTestDRPCOption) {
	// The server offers a hybrid post-quantum group and a classical one, so each
	// client below gets the group it offers. The override also applies to the
	// in-process RPC client.
	defer testutils.TestingHook(
		&security.CurvePreferencesOverride, []tls.CurveID{tls.X25519MLKEM768, tls.CurveP256},
	)()

	ctx := context.Background()
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{DefaultDRPCOption: drpcOption})
	defer srv.Stopper().Stop(ctx)
	// The listeners, and the registry holding their counters, belong to the
	// system layer.
	s := srv.SystemLayer()
	counters := tlsHandshakeCounters(t, srv)

	pgURL, cleanup := s.PGUrl(t, serverutils.User(username.RootUser), serverutils.ClientCerts(true))
	defer cleanup()
	for _, tc := range []struct {
		name            string
		clientCurve     tls.CurveID
		maxVersion      uint16
		expectedVersion uint16
	}{
		{name: "classical group", clientCurve: tls.CurveP256, expectedVersion: tls.VersionTLS13},
		{name: "hybrid post-quantum group", clientCurve: tls.X25519MLKEM768, expectedVersion: tls.VersionTLS13},
		{name: "TLS 1.2", clientCurve: tls.CurveP256, maxVersion: tls.VersionTLS12, expectedVersion: tls.VersionTLS12},
	} {
		t.Run("sql/"+tc.name, func(t *testing.T) {
			cfg, err := pgx.ParseConfig(pgURL.String())
			require.NoError(t, err)
			tlsConfigs := []*tls.Config{cfg.TLSConfig}
			for _, fb := range cfg.Fallbacks {
				tlsConfigs = append(tlsConfigs, fb.TLSConfig)
			}
			for _, c := range tlsConfigs {
				if c != nil {
					c.CurvePreferences = []tls.CurveID{tc.clientCurve}
					c.MaxVersion = tc.maxVersion
				}
			}
			conn, err := pgx.ConnectConfig(ctx, cfg)
			require.NoError(t, err)
			require.NoError(t, conn.Close(ctx))

			// No other SQL client connects to the server over TLS, so each label
			// combination counts exactly this connection.
			require.Equal(t, int64(1),
				counters[sqlHandshakesMetric].Count(handshakeLabels(tc.clientCurve, tc.expectedVersion)))
		})
	}

	t.Run("rpc", func(t *testing.T) {
		labels := handshakeLabels(tls.X25519MLKEM768, tls.VersionTLS13)
		before := counters[rpcHandshakesMetric].Count(labels)
		_, err := s.RPCClientConnE(username.RootUserName())
		require.NoError(t, err)
		// The server's own RPC connections are counted too, so only an increase
		// is asserted.
		require.Greater(t, counters[rpcHandshakesMetric].Count(labels), before)
	})

	t.Run("http", func(t *testing.T) {
		httpClient, transport, err := s.GetUnauthenticatedHTTPClientWithTransport()
		require.NoError(t, err)
		defer httpClient.CloseIdleConnections()
		// Force a new handshake rather than reusing a pooled connection.
		httpClient.CloseIdleConnections()
		transport.DisableKeepAlives = true
		transport.TLSClientConfig.CurvePreferences = []tls.CurveID{tls.CurveP256}

		resp, err := httpClient.Get(s.AdminURL().String() + "/_status/vars")
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.GreaterOrEqual(t,
			counters[httpHandshakesMetric].Count(handshakeLabels(tls.CurveP256, tls.VersionTLS13)), int64(1))
	})

	// Every recorded handshake, including the server's own RPC connections, must
	// have completed: an incomplete one would be labeled with no group and a
	// zero version.
	for name, cv := range counters {
		for _, m := range cv.ToPrometheusMetrics() {
			labels := metric.PromLabelsToMap(m.Label)
			require.Contains(t, []string{"TLS 1.2", "TLS 1.3"}, labels[security.LabelTLSVersion], "%s: %v", name, labels)
			require.NotEqual(t, "none", labels[security.LabelTLSKeyExchangeGroup], "%s: %v", name, labels)
		}
	}
}
