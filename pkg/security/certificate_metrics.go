// Copyright 2023 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package security

import (
	"github.com/cockroachdb/cockroach/pkg/util/metric"
	"github.com/cockroachdb/cockroach/pkg/util/metric/aggmetric"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
)

const SQLUserLabel = "sql_user"

// Metrics is a metric.Struct for certificates.
type Metrics struct {
	// CA certificate expirations.
	CAExpiration       *metric.FunctionalGauge
	ClientCAExpiration *metric.FunctionalGauge
	UICAExpiration     *metric.FunctionalGauge
	TenantCAExpiration *metric.FunctionalGauge

	// Certificate expirations.
	NodeExpiration       *metric.FunctionalGauge
	NodeClientExpiration *metric.FunctionalGauge
	UIExpiration         *metric.FunctionalGauge
	TenantExpiration     *metric.FunctionalGauge
	// ClientExpiration is an aggregate metric, containing child metrics for all
	// users that have done cert auth with this node.
	// The children are labeled by SQL user.
	// The top-level aggregated value for this metric is not meaningful
	// (it sums up all the minimum expirations of all users).
	ClientExpiration *aggmetric.AggGauge

	// Below are TTL metrics which mirror the above expiration metrics.
	// Instead of returning the unix time in seconds however, they
	// return the number of seconds till expiration.
	CATTL         *metric.FunctionalGauge
	TenantTTL     *metric.FunctionalGauge
	TenantCATTL   *metric.FunctionalGauge
	UITTL         *metric.FunctionalGauge
	UICATTL       *metric.FunctionalGauge
	ClientCATTL   *metric.FunctionalGauge
	NodeTTL       *metric.FunctionalGauge
	NodeClientTTL *metric.FunctionalGauge
	ClientTTL     *aggmetric.AggFunctionalGauge

	// HTTPTLSHandshakes counts inbound HTTP TLS handshakes with the UI server
	// config, by negotiated key exchange group and TLS version. It includes
	// handshakes the client aborts after the server's verification; see
	// newUIServerTLSConfig.
	HTTPTLSHandshakes *metric.CounterVec
}

var _ metric.Struct = (*Metrics)(nil)

// MetricStruct indicates that Metrics is a metric.Struct.
func (m *Metrics) MetricStruct() {}

var (
	metaCAExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.ca",
		Help:         "Expiration for the CA certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ca"),
	}
	metaClientCAExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.client-ca",
		Help:         "Expiration for the client CA certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client-ca"),
	}
	metaClientExpiration = metric.Metadata{
		Name: "security.certificate.expiration.client",
		Help: "Minimum expiration for client certificates, labeled by SQL user. 0 means no " +
			"certificate or error. ",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client"),
	}
	metaUICAExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.ui-ca",
		Help:         "Expiration for the UI CA certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ui-ca"),
	}
	metaNodeExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.node",
		Help:         "Expiration for the node certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "node"),
	}
	metaNodeClientExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.node-client",
		Help:         "Expiration for the node's client certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "node-client"),
	}
	metaUIExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.ui",
		Help:         "Expiration for the UI certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		Visibility:   metric.Metadata_ESSENTIAL,
		Category:     metric.Metadata_EXPIRATIONS,
		HowToUse:     "See Description.",
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ui"),
	}
	metaTenantCAExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.ca-client-tenant",
		Help:         "Expiration for the Tenant Client CA certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ca-client-tenant"),
	}
	metaTenantExpiration = metric.Metadata{
		Name:         "security.certificate.expiration.client-tenant",
		Help:         "Expiration for the Tenant Client certificate. 0 means no certificate or error.",
		Measurement:  "Certificate Expiration",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.expiration",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client-tenant"),
	}

	metaCATTL = metric.Metadata{
		Name:         "security.certificate.ttl.ca",
		Help:         "Seconds till expiration for the CA certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ca"),
	}
	metaClientCATTL = metric.Metadata{
		Name:         "security.certificate.ttl.client-ca",
		Help:         "Seconds till expiration for the client CA certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client-ca"),
	}
	metaClientTTL = metric.Metadata{
		Name:         "security.certificate.ttl.client",
		Help:         "Seconds till expiration for the client certificates, labeled by SQL user. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client"),
	}
	metaUICATTL = metric.Metadata{
		Name:         "security.certificate.ttl.ui-ca",
		Help:         "Seconds till expiration for the UI CA certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ui-ca"),
	}
	metaNodeTTL = metric.Metadata{
		Name:         "security.certificate.ttl.node",
		Help:         "Seconds till expiration for the node certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "node"),
	}
	metaNodeClientTTL = metric.Metadata{
		Name:         "security.certificate.ttl.node-client",
		Help:         "Seconds till expiration for the node's client certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "node-client"),
	}
	metaUITTL = metric.Metadata{
		Name:         "security.certificate.ttl.ui",
		Help:         "Seconds till expiration for the UI certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ui"),
	}
	metaTenantCATTL = metric.Metadata{
		Name:         "security.certificate.ttl.ca-client-tenant",
		Help:         "Seconds till expiration for the Tenant Client CA certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "ca-client-tenant"),
	}
	metaTenantTTL = metric.Metadata{
		Name:         "security.certificate.ttl.client-tenant",
		Help:         "Seconds till expiration for the Tenant Client certificate. 0 means expired, no certificate or error.",
		Measurement:  "Certificate TTL",
		Unit:         metric.Unit_TIMESTAMP_SEC,
		LabeledName:  "security.certificate.ttl",
		StaticLabels: metric.MakeLabelPairs(metric.LabelCertificateType, "client-tenant"),
	}

	metaHTTPTLSHandshakes = metric.Metadata{
		Name:        "security.tls.handshakes.http",
		Help:        "Inbound HTTP connections by negotiated TLS key exchange group and TLS version. Counted before the client's final handshake message, so unlike the SQL and RPC counters it includes clients that then abort the handshake. With TLS 1.3, these include clients that do not trust the server certificate",
		Measurement: "Connections",
		Unit:        metric.Unit_COUNT,
		Visibility:  metric.Metadata_SUPPORT,
	}
)

// certClosure defines a way to expose a certificate to the below metric types.
// Closures are used to expose certificates instead of direct references,
// because the references can become outdated if the system loads new
// certificates.
type certClosure func() *CertInfo

func expirationGauge(metadata metric.Metadata, certFunc certClosure) *metric.FunctionalGauge {
	return metric.NewFunctionalGauge(metadata, func() int64 {
		ci := certFunc()
		if ci != nil && ci.Error == nil {
			return ci.ExpirationTime.Unix()
		} else {
			return 0
		}
	})
}

func ttlGauge(
	metadata metric.Metadata, certFunc certClosure, ts timeutil.TimeSource,
) *metric.FunctionalGauge {
	return metric.NewFunctionalGauge(metadata, func() int64 {
		ci := certFunc()
		if ci != nil && ci.Error == nil {
			expiry := ci.ExpirationTime.Unix()
			sec := timeutil.Unix(expiry, 0).Sub(ts.Now()).Seconds()
			if sec < 0 {
				return 0
			}
			return int64(sec)
		} else {
			return 0
		}
	})
}

var defaultTimeSource = timeutil.DefaultTimeSource{}

// createMetrics makes metrics using the certificate values on the manager.
// If the corresponding certificate is missing or invalid (Error != nil), we reset the
// metric to zero.
// The returned FunctionalGauge closures acquire cm.mu internally when read.
func createMetrics(cm *CertificateManager) *Metrics {
	ts := cm.timeSource
	if ts == nil {
		ts = defaultTimeSource
	}
	b := aggmetric.MakeBuilder(SQLUserLabel)
	return &Metrics{
		CAExpiration:         expirationGauge(metaCAExpiration, cm.CACert),
		TenantExpiration:     expirationGauge(metaTenantExpiration, cm.TenantCert),
		TenantCAExpiration:   expirationGauge(metaTenantCAExpiration, cm.TenantCACert),
		UIExpiration:         expirationGauge(metaUIExpiration, cm.UICert),
		UICAExpiration:       expirationGauge(metaUICAExpiration, cm.UICACert),
		ClientExpiration:     b.Gauge(metaClientExpiration),
		ClientCAExpiration:   expirationGauge(metaClientCAExpiration, cm.ClientCACert),
		NodeExpiration:       expirationGauge(metaNodeExpiration, cm.NodeCert),
		NodeClientExpiration: expirationGauge(metaNodeClientExpiration, cm.NodeClientCert),

		CATTL:         ttlGauge(metaCATTL, cm.CACert, ts),
		TenantTTL:     ttlGauge(metaTenantTTL, cm.TenantCert, ts),
		TenantCATTL:   ttlGauge(metaTenantCATTL, cm.TenantCACert, ts),
		UITTL:         ttlGauge(metaUITTL, cm.UICert, ts),
		UICATTL:       ttlGauge(metaUICATTL, cm.UICACert, ts),
		ClientTTL:     b.FunctionalGauge(metaClientTTL, func(cvs []int64) int64 { return 0 }),
		ClientCATTL:   ttlGauge(metaClientCATTL, cm.ClientCACert, ts),
		NodeTTL:       ttlGauge(metaNodeTTL, cm.NodeCert, ts),
		NodeClientTTL: ttlGauge(metaNodeClientTTL, cm.NodeClientCert, ts),

		HTTPTLSHandshakes: NewTLSHandshakeCounter(metaHTTPTLSHandshakes),
	}
}
