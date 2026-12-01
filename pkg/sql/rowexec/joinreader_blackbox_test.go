// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package rowexec_test

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/sql"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/desctestutils"
	"github.com/cockroachdb/cockroach/pkg/sql/execinfra"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/encoding"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/cockroach/pkg/util/tracing"
	"github.com/cockroachdb/cockroach/pkg/util/tracing/tracingpb"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Check that the join reader uses bytes limits on its lookups.
func TestJoinReaderUsesBatchLimit(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	recCh := make(chan tracingpb.Recording, 1)
	joinQuery := "SELECT count(1) FROM (SELECT * FROM test.b NATURAL INNER LOOKUP JOIN test.a)"
	srv, sqlDB, kvDB := serverutils.StartServer(t, base.TestServerArgs{
		Knobs: base.TestingKnobs{
			SQLExecutor: &sql.ExecutorTestingKnobs{
				// Get a recording for the join query.
				WithStatementTrace: func(trace tracingpb.Recording, stmt string) {
					if stmt == joinQuery {
						recCh <- trace
					}
				},
			},
			// Make the join's bytes limit artificially low so that we don't need too
			// big of a table to hit it.
			DistSQL: &execinfra.TestingKnobs{
				JoinReaderBatchBytesLimit: 1000,
			},
		},
	})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	// Disable the usage of the streamer since this test is designed for the old
	// non-streamer code path.
	// TODO(yuzefovich): remove the test altogether when the corresponding
	// cluster setting is removed (i.e. only the streamer code path remains).
	_, err := sqlDB.Exec("SET streamer_enabled = false;")
	require.NoError(t, err)

	// We're going to create a table with enough rows to exceed a batch's memory
	// limit. This table will represent the lookup side of a lookup join.
	const numRows = 50
	sqlutils.CreateTable(
		t,
		sqlDB,
		"a",
		"a INT, b int, PRIMARY KEY (a,b)",
		numRows,
		// rows will look like (1, <n>)
		sqlutils.ToRowFn(
			func(row int) tree.Datum {
				return tree.NewDInt(tree.DInt(1))
			},
			sqlutils.RowIdxFn,
		),
	)
	sqlutils.CreateTable(
		t,
		sqlDB,
		"b",
		"a INT PRIMARY KEY",
		1, /* numRows */
		sqlutils.ToRowFn(
			func(row int) tree.Datum {
				return tree.NewDInt(tree.DInt(1))
			}),
	)
	r := sqlDB.QueryRow(joinQuery)
	var rows int
	require.NoError(t, r.Scan(&rows))
	require.Equal(t, numRows, rows)

	// Look at the trace for the join and count how many (batch-)requests there
	// were on the lookup side. We expect more than one of them (it would be only
	// one if there was no limit on the size of results).
	rec := <-recCh
	desc := desctestutils.TestingGetPublicTableDescriptor(kvDB, s.Codec(), "test", "a")
	tableID := desc.TableDesc().ID
	sp, ok := rec.FindSpan("join reader")
	require.True(t, ok)
	var tenantPrefix string
	if srv.StartedDefaultTestTenant() {
		tenantPrefix = fmt.Sprintf("/Tenant/%s", serverutils.TestTenantID())
	}
	require.Greater(t, tracing.CountLogMessages(sp, fmt.Sprintf("Scan %s/Table/%d", tenantPrefix, tableID)), 1)
}

// TestIndexJoinRowCountAssertion verifies that index joins in both execution
// engines fail when a secondary index entry has no matching primary index row,
// and that they log the mismatch instead when the assertion is disabled.
func TestIndexJoinRowCountAssertion(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	srv, sqlDB, kvDB := serverutils.StartServer(t, base.TestServerArgs{})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()
	r := sqlutils.MakeSQLRunner(sqlDB)

	r.Exec(t, `CREATE TABLE t (k INT PRIMARY KEY, v INT, w INT, INDEX v_idx (v))`)
	r.Exec(t, `INSERT INTO t VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)`)

	// Corrupt the table by deleting the primary index row for k=2, leaving its
	// v_idx entry dangling.
	tableDesc := desctestutils.TestingGetPublicTableDescriptor(kvDB, s.Codec(), "defaultdb", "t")
	pkPrefix := s.Codec().IndexPrefix(uint32(tableDesc.GetID()), uint32(tableDesc.GetPrimaryIndexID()))
	key := roachpb.Key(encoding.EncodeVarintAscending(pkPrefix, 2))
	_, err := kvDB.DelRange(ctx, key, key.PrefixEnd(), false /* returnKeys */)
	require.NoError(t, err)

	const query = `SELECT k, v, w FROM t@v_idx WHERE v > 0 ORDER BY k`
	for _, vectorize := range []string{"on", "off"} {
		t.Run("vectorize="+vectorize, func(t *testing.T) {
			r.Exec(t, "SET vectorize = "+vectorize)

			execinfra.IndexLookupIntegrityAssertionDisabled.Override(ctx, &s.ClusterSettings().SV, false)
			_, err := sqlDB.Exec(query)
			var pqErr *pq.Error
			require.ErrorAs(t, err, &pqErr)
			require.Regexp(t, fmt.Sprintf(`table %d \(t\) might have a dangling or duplicate index `+
				`entry \(txn [0-9a-f-]+, read timestamp \S+\): expected to fetch \d+ rows, found \d+`,
				tableDesc.GetID()), pqErr.Message)
			require.Contains(t, pqErr.Hint, "run INSPECT TABLE t to check for index corruption")

			execinfra.IndexLookupIntegrityAssertionDisabled.Override(ctx, &s.ClusterSettings().SV, true)
			startTime := timeutil.Now().UnixNano()
			r.CheckQueryResults(t, query, [][]string{{"1", "10", "100"}, {"3", "30", "300"}})

			// Each engine's rate limiter is per process, so this check relies on it
			// not having fired yet in this process (e.g. go test -count=2 would fail).
			log.FlushFiles()
			entries, err := log.FetchEntriesFromFiles(
				startTime, math.MaxInt64, 100,
				regexp.MustCompile(`expected to fetch \d+ rows, found \d+`),
				log.WithMarkedSensitiveData,
			)
			require.NoError(t, err)
			require.NotEmpty(t, entries)
		})
	}
}
