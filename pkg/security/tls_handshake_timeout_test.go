// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security

import (
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/security/certnames"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/stretchr/testify/require"
)

// TestTLSCipherRestrictHandshakeTimesOut verifies that the eager handshake
// driven by TLSCipherRestrict is bounded: a peer that completes TCP but never
// sends its handshake flight must not pin the goroutine indefinitely. The test
// lives in the internal package so it can shorten tlsHandshakeTimeout.
func TestTLSCipherRestrictHandshakeTimesOut(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	// A non-empty allowlist makes TLSCipherRestrict drive the handshake.
	require.NoError(t, SetTLSCipherSuitesConfigured([]string{"TLS_AES_128_GCM_SHA256"}))
	defer func() { require.NoError(t, SetTLSCipherSuitesConfigured(nil)) }()

	defer func(old time.Duration) { tlsHandshakeTimeout = old }(tlsHandshakeTimeout)
	tlsHandshakeTimeout = 100 * time.Millisecond

	cm, err := NewCertificateManager(certnames.EmbeddedCertsDir, CommandTLSSettings{})
	require.NoError(t, err)
	serverCfg, err := cm.GetServerTLSConfig()
	require.NoError(t, err)

	// The client end never writes, so the server handshake blocks reading the
	// ClientHello on the pipe, which honors the deadline set by restrictFn.
	srv, clt := net.Pipe()
	defer func() { _ = srv.Close() }()
	defer func() { _ = clt.Close() }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = TLSCipherRestrict(tls.Server(srv, serverCfg))
	}()

	select {
	case <-done:
		// Returned promptly because the handshake deadline fired.
	case <-time.After(30 * time.Second):
		t.Fatal("TLSCipherRestrict did not return; the handshake was not bounded by a timeout")
	}
}

// TestTLSCipherRestrictClearsDeadlineOnSuccess verifies that after a successful
// handshake TLSCipherRestrict clears the deadline it set. A leftover deadline
// would later fire on the serving path, killing long-lived connections with a
// spurious os.ErrDeadlineExceeded.
func TestTLSCipherRestrictClearsDeadlineOnSuccess(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	// Allow all TLS 1.3 cipher suites so the negotiated one always passes the
	// restrict check regardless of which the handshake selects.
	require.NoError(t, SetTLSCipherSuitesConfigured([]string{
		"TLS_AES_128_GCM_SHA256",
		"TLS_AES_256_GCM_SHA384",
		"TLS_CHACHA20_POLY1305_SHA256",
	}))
	defer func() { require.NoError(t, SetTLSCipherSuitesConfigured(nil)) }()

	defer func(old time.Duration) { tlsHandshakeTimeout = old }(tlsHandshakeTimeout)
	tlsHandshakeTimeout = 50 * time.Millisecond

	cm, err := NewCertificateManager(certnames.EmbeddedCertsDir, CommandTLSSettings{})
	require.NoError(t, err)
	serverCfg, err := cm.GetServerTLSConfig()
	require.NoError(t, err)
	clientCfg, err := cm.GetNodeClientTLSConfig()
	require.NoError(t, err)
	serverCfg.MinVersion = tls.VersionTLS13
	clientCfg.MinVersion = tls.VersionTLS13
	clientCfg.ServerName = "localhost"

	srv, clt := net.Pipe()
	defer func() { _ = srv.Close() }()
	defer func() { _ = clt.Close() }()

	srvConn := tls.Server(srv, serverCfg)
	cltConn := tls.Client(clt, clientCfg)

	// Drive the client handshake concurrently; TLSCipherRestrict drives the
	// server side and, on success, must clear the deadline it set.
	clientErr := make(chan error, 1)
	go func() { clientErr <- cltConn.Handshake() }()
	require.NoError(t, TLSCipherRestrict(srvConn))
	require.NoError(t, <-clientErr)

	// Sleep past the shortened timeout so that a deadline left over from the
	// handshake would already have elapsed.
	time.Sleep(2 * tlsHandshakeTimeout)

	// A post-handshake exchange must still succeed. If the deadline reset were
	// dropped, this read would fail with os.ErrDeadlineExceeded.
	const msg = "ping"
	writeErr := make(chan error, 1)
	go func() {
		_, err := cltConn.Write([]byte(msg))
		writeErr <- err
	}()
	buf := make([]byte, len(msg))
	_, err = io.ReadFull(srvConn, buf)
	require.NoError(t, err)
	require.NoError(t, <-writeErr)
	require.Equal(t, msg, string(buf))
}
