// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package inspect

import (
	"context"
	"slices"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/sql"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/desctestutils"
	"github.com/cockroachdb/cockroach/pkg/sql/rowenc"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondata"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/encoding"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/stretchr/testify/require"
)

// TestEmptyRegionSpanPredicate checks the bounds getPredicateAndQueryArgs
// derives for an empty span of a REGIONAL BY ROW table that starts or ends at
// the PrefixEnd of a region prefix, such as the spans spanForFullRegion
// produces. Such a key does not decode as a key, so it must be bounded by its
// region instead.
//
// The bounds are evaluated against a second table with the same primary key
// columns that has rows inside each span, since the inspected table has none.
func TestEmptyRegionSpanPredicate(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	s, db, kvDB := serverutils.StartServer(t, base.TestServerArgs{})
	defer s.Stopper().Stop(ctx)

	codec := s.ApplicationLayer().Codec()
	execCfg := s.ApplicationLayer().ExecutorConfig().(sql.ExecutorConfig)
	cfg := &execCfg.DistSQLSrv.ServerConfig
	ie := s.ApplicationLayer().InternalExecutor().(*sql.InternalExecutor)
	r := sqlutils.MakeSQLRunner(db)

	r.Exec(t, `CREATE DATABASE test`)
	// Enum values sort in declaration order, so us-central1 lies between the
	// other two regions.
	r.Exec(t, `CREATE TYPE test.region_enum AS ENUM ('us-east1', 'us-central1', 'us-west1')`)
	for _, tbl := range []string{"t", "probe"} {
		r.Exec(t, `CREATE TABLE test.`+tbl+` (
			crdb_region test.region_enum NOT NULL,
			id INT NOT NULL,
			PRIMARY KEY (crdb_region, id)
		)`)
	}
	// The inspected table t is empty, so every span is empty. The probe table
	// has rows in every region, including 5 rows in us-east1 at or above id 100
	// and 3 rows in us-central1.
	r.Exec(t, `INSERT INTO test.probe SELECT r::test.region_enum, i
		FROM unnest(ARRAY['us-east1', 'us-central1', 'us-west1']) AS r, generate_series(1, 3) AS g(i)`)
	r.Exec(t, `INSERT INTO test.probe SELECT 'us-east1', i FROM generate_series(100, 104) AS g(i)`)

	var timestampStr string
	r.QueryRow(t, "SELECT cluster_logical_timestamp()::STRING").Scan(&timestampStr)
	asOf, err := hlc.ParseHLC(timestampStr)
	require.NoError(t, err)

	// Load a hydrated descriptor so the region enum can be encoded.
	basicDesc := desctestutils.TestingGetPublicTableDescriptor(kvDB, codec, "test", "t")
	tableDesc, err := loadTableDesc(ctx, &execCfg, basicDesc.GetID(), basicDesc.GetVersion(), asOf)
	require.NoError(t, err)
	pkColNames := tableDesc.TableDesc().PrimaryIndex.KeyColumnNames

	eastSpan, err := spanForFullRegion(cfg, tableDesc, "us-east1")
	require.NoError(t, err)
	centralSpan, err := spanForFullRegion(cfg, tableDesc, "us-central1")
	require.NoError(t, err)
	// The tail of us-east1 after its last row, as when a range boundary falls
	// past the last row: [/us-east1/100, /us-east1.PrefixEnd()).
	tailStart := encoding.EncodeVarintAscending(eastSpan.Key.Clone(), 100)

	for _, tc := range []struct {
		name          string
		span          roachpb.Span
		expectedProbe int
	}{
		{name: "region with no rows", span: centralSpan, expectedProbe: 3},
		{name: "empty tail of region", span: roachpb.Span{Key: tailStart, EndKey: eastSpan.EndKey}, expectedProbe: 5},
		// A range starting after a region, as when the whole primary index is
		// partitioned at range boundaries. It ends at a PrefixEnd too, since
		// this branch always renders an inclusive end bound:
		// [/us-east1.PrefixEnd(), /us-central1.PrefixEnd()).
		{name: "gap after region", span: roachpb.Span{Key: eastSpan.EndKey, EndKey: centralSpan.EndKey}, expectedProbe: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			predicate, args, hasRows, err := getPredicateAndQueryArgs(
				ctx, cfg, tc.span, tableDesc, tableDesc.GetPrimaryIndex(), asOf, pkColNames,
				1 /* endPlaceholderOffset */, true, /* needBoundsWhenEmpty */
			)
			require.NoError(t, err)
			require.False(t, hasRows, "span should be empty")
			row, err := ie.QueryRowEx(ctx, "count-probe", nil, /* txn */
				sessiondata.NodeUserSessionDataOverride,
				"SELECT count(*) FROM test.probe WHERE "+predicate, args...)
			require.NoError(t, err)
			require.Equal(t, tc.expectedProbe, int(tree.MustBeDInt(row[0])), "predicate: %s", predicate)
		})
	}
}

// TestEmptyIntPrefixEndSpanPredicate checks the bounds getPredicateAndQueryArgs
// derives for an empty span that starts at key(255).PrefixEnd(), such as the
// range after a list partition on 255. The INT 255 encodes as f6 ff, and
// PrefixEnd drops the trailing 0xff byte before incrementing, so the start key
// ends in f7 and decrementing it does not recover the prefix.
func TestEmptyIntPrefixEndSpanPredicate(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	s, db, kvDB := serverutils.StartServer(t, base.TestServerArgs{})
	defer s.Stopper().Stop(ctx)

	codec := s.ApplicationLayer().Codec()
	execCfg := s.ApplicationLayer().ExecutorConfig().(sql.ExecutorConfig)
	cfg := &execCfg.DistSQLSrv.ServerConfig
	ie := s.ApplicationLayer().InternalExecutor().(*sql.InternalExecutor)
	r := sqlutils.MakeSQLRunner(db)

	r.Exec(t, `CREATE DATABASE test`)
	for _, tbl := range []string{"t", "probe"} {
		r.Exec(t, `CREATE TABLE test.`+tbl+` (k INT NOT NULL, id INT NOT NULL, PRIMARY KEY (k, id))`)
	}
	// The inspected table t is empty. Of the probe table's rows, only those with
	// 255 < k < 300 lie in the span. There is no row at k = 300, since this
	// branch renders the span's end bound inclusively.
	r.Exec(t, `INSERT INTO test.probe VALUES (255, 1), (256, 1), (299, 1)`)

	var timestampStr string
	r.QueryRow(t, "SELECT cluster_logical_timestamp()::STRING").Scan(&timestampStr)
	asOf, err := hlc.ParseHLC(timestampStr)
	require.NoError(t, err)
	tableDesc := desctestutils.TestingGetPublicTableDescriptor(kvDB, codec, "test", "t")
	pkColNames := tableDesc.TableDesc().PrimaryIndex.KeyColumnNames

	prefix := rowenc.MakeIndexKeyPrefix(codec, tableDesc.GetID(), tableDesc.GetPrimaryIndex().GetID())
	span := roachpb.Span{
		Key:    roachpb.Key(encoding.EncodeVarintAscending(slices.Clone(prefix), 255)).PrefixEnd(),
		EndKey: encoding.EncodeVarintAscending(slices.Clone(prefix), 300),
	}
	predicate, args, hasRows, err := getPredicateAndQueryArgs(
		ctx, cfg, span, tableDesc, tableDesc.GetPrimaryIndex(), asOf, pkColNames,
		1 /* endPlaceholderOffset */, true, /* needBoundsWhenEmpty */
	)
	require.NoError(t, err)
	require.False(t, hasRows, "span should be empty")
	row, err := ie.QueryRowEx(ctx, "count-probe", nil, /* txn */
		sessiondata.NodeUserSessionDataOverride,
		"SELECT count(*) FROM test.probe WHERE "+predicate, args...)
	require.NoError(t, err)
	require.Equal(t, 2, int(tree.MustBeDInt(row[0])), "predicate: %s", predicate)
}
