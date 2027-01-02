// Copyright 2024 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package changefeedccl

import (
	"context"
	"fmt"
	"hash/crc32"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/ccl/changefeedccl/changefeedbase"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/cidr"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// TestPulsarParams tests the validity of pulsar sink parameters.
func TestPulsarParams(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	s, stopServer := makeServer(t)
	defer stopServer()

	sqlDB := sqlutils.MakeSQLRunner(s.DB)
	sqlDB.Exec(t, `CREATE TABLE foo (a INT PRIMARY KEY, b STRING)`)

	for _, tc := range []struct {
		name          string
		uri           string
		expectedError string
	}{
		{
			name:          "topic_prefix",
			uri:           "pulsar://nope/?topic_prefix=foo",
			expectedError: "topic_prefix is not yet supported",
		},
		{
			name:          "topic_name",
			uri:           "pulsar://nope/?topic_name=foo",
			expectedError: "topic_name is not yet supported",
		},
		{
			name:          "schema_topic",
			uri:           "pulsar://nope/?schema_topic=foo",
			expectedError: "schema_topic is not yet supported",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqlDB.ExpectErr(
				t, tc.expectedError,
				fmt.Sprintf(`CREATE CHANGEFEED FOR foo INTO '%s'`, tc.uri),
			)
		})
	}
}

// resolvedPulsarProducer is a pulsar.Producer which reports err for every
// message.
type resolvedPulsarProducer struct {
	pulsar.Producer
	err error
}

func (p *resolvedPulsarProducer) SendAsync(
	_ context.Context,
	m *pulsar.ProducerMessage,
	f func(pulsar.MessageID, *pulsar.ProducerMessage, error),
) {
	f(nil, m, p.err)
}

func (p *resolvedPulsarProducer) Flush() error { return nil }

// TestPulsarSinkResolvedMessageMetric tests that a resolved message is counted
// only if it was delivered.
func TestPulsarSinkResolvedMessageMetric(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	aggMetrics := MakeMetrics(base.DefaultHistogramWindowInterval(), cidr.NewTestLookup())
	metrics, err := aggMetrics.(*Metrics).AggMetrics.getOrCreateScope("")
	require.NoError(t, err)

	var targets changefeedbase.Targets
	targets.Add(changefeedbase.Target{StatementTimeName: "foo"})
	topicNamer, err := MakeTopicNamer(targets)
	require.NoError(t, err)

	producer := &resolvedPulsarProducer{err: errors.New("delivery failed")}
	sink := &pulsarSink{
		parallelism:    1,
		hasher:         crc32.New(crc32.IEEETable),
		topicNamer:     topicNamer,
		metrics:        metrics,
		errCh:          make(chan error, 1),
		topicProducers: map[string]pulsar.Producer{"foo": producer},
	}

	err = sink.EmitResolvedTimestamp(ctx, resolvedEncoder{}, hlc.Timestamp{WallTime: 1})
	require.ErrorContains(t, err, "delivery failed")
	require.Equal(t, int64(0), metrics.EmittedResolvedMessages.Value())

	producer.err = nil
	err = sink.EmitResolvedTimestamp(ctx, resolvedEncoder{}, hlc.Timestamp{WallTime: 2})
	require.NoError(t, err)
	require.Equal(t, int64(1), metrics.EmittedResolvedMessages.Value())
}
