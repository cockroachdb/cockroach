// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security

import (
	"crypto/tls"

	"github.com/cockroachdb/cockroach/pkg/util/metric"
)

// Label names of the counters returned by NewTLSHandshakeCounter.
const (
	LabelTLSKeyExchangeGroup = "key_exchange_group"
	LabelTLSVersion          = "tls_version"
)

// NewTLSHandshakeCounter returns a counter of inbound TLS handshakes, labeled
// by the negotiated key exchange group and TLS version. Each inbound listener
// (SQL, RPC, HTTP) owns one, so an operator can tell, for example, how many SQL
// connections negotiated a post-quantum hybrid group such as X25519MLKEM768 and
// how many fell back to a classical one.
//
// The label values are bounded by the server, not by clients: the server only
// negotiates TLS 1.2 and 1.3, and only groups from its own
// tls.Config.CurvePreferences or, when that field is unset (as in production),
// from Go's default list.
func NewTLSHandshakeCounter(meta metric.Metadata) *metric.CounterVec {
	return metric.NewExportedCounterVec(meta, []string{LabelTLSKeyExchangeGroup, LabelTLSVersion})
}

// TLSKeyExchangeGroupName names a negotiated key exchange group for metrics
// and logs. A zero CurveID means that no (EC)DHE key exchange ran, which only
// happens with TLS 1.2 RSA key transport cipher suites, and is named "none".
func TLSKeyExchangeGroupName(id tls.CurveID) string {
	if id == 0 {
		return "none"
	}
	return id.String()
}

// RecordTLSHandshake increments cv for one inbound handshake whose negotiated
// state is cs.
func RecordTLSHandshake(cv *metric.CounterVec, cs tls.ConnectionState) {
	cv.Inc(map[string]string{
		LabelTLSKeyExchangeGroup: TLSKeyExchangeGroupName(cs.CurveID),
		LabelTLSVersion:          tls.VersionName(cs.Version),
	}, 1)
}
