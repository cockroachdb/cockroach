// Copyright 2027 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package changefeedccl

import (
	"context"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/util/cidr"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/retry"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// resolvedSinkClient is a SinkClient whose FlushResolvedPayload returns err.
type resolvedSinkClient struct {
	SinkClient
	err error
}

func (c *resolvedSinkClient) FlushResolvedPayload(
	context.Context, []byte, func(func(topic string) error) error, retry.Options,
) error {
	return c.err
}

func (c *resolvedSinkClient) Close() error { return nil }

// resolvedEncoder is an Encoder which can only encode resolved timestamps.
type resolvedEncoder struct {
	Encoder
}

func (resolvedEncoder) EncodeResolvedTimestamp(
	context.Context, string, hlc.Timestamp,
) ([]byte, error) {
	return []byte(`{"resolved":"1.0000000000"}`), nil
}

// TestBatchingSinkResolvedMessageMetric tests that a resolved message is counted
// only if it was delivered.
func TestBatchingSinkResolvedMessageMetric(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	aggMetrics := MakeMetrics(base.DefaultHistogramWindowInterval(), cidr.NewTestLookup())
	metrics, err := aggMetrics.(*Metrics).AggMetrics.getOrCreateScope("")
	require.NoError(t, err)

	client := &resolvedSinkClient{err: errors.New("delivery failed")}
	sink := makeBatchingSink(ctx, sinkTypeWebhook, client, 0 /* minFlushFrequency */, retry.Options{},
		1 /* numWorkers */, nil /* topicNamer */, nilPacerFactory, timeutil.DefaultTimeSource{},
		metrics, cluster.MakeTestingClusterSettings()).(*batchingSink)
	defer func() { require.NoError(t, sink.Close()) }()

	err = sink.EmitResolvedTimestamp(ctx, resolvedEncoder{}, hlc.Timestamp{WallTime: 1})
	require.ErrorContains(t, err, "delivery failed")
	require.Equal(t, int64(0), metrics.EmittedResolvedMessages.Value())

	client.err = nil
	err = sink.EmitResolvedTimestamp(ctx, resolvedEncoder{}, hlc.Timestamp{WallTime: 2})
	require.NoError(t, err)
	require.Equal(t, int64(1), metrics.EmittedResolvedMessages.Value())
}
