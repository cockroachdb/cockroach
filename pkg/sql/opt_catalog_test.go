// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sql_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/jobs"
	"github.com/cockroachdb/cockroach/pkg/sql"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scexec"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scop"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scplan"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/stretchr/testify/require"
)

// TestSynthesizedUniqueConstraintNotTrustedDuringIndexAdd verifies that the
// optimizer does not rely on the UNIQUE WITHOUT INDEX constraint synthesized
// for an implicitly partitioned or hash-sharded unique index while that index
// is being added to a table with duplicates.
func TestSynthesizedUniqueConstraintNotTrustedDuringIndexAdd(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()

	// At the pause point stored in block, the schema change sends a channel on
	// reached and waits for it to be closed.
	type pausePoint int32
	const (
		_ pausePoint = iota
		beforeBackfill
		beforeValidation
	)
	var block atomic.Int32
	reached := make(chan chan struct{})
	pause := func(at pausePoint) {
		if block.CompareAndSwap(int32(at), 0) {
			resume := make(chan struct{})
			reached <- resume
			<-resume
		}
	}

	srv, sqlDB, _ := serverutils.StartServer(t, base.TestServerArgs{
		Knobs: base.TestingKnobs{
			JobsTestingKnobs: jobs.NewTestingKnobsWithShortIntervals(),
			SQLDeclarativeSchemaChanger: &scexec.TestingKnobs{
				BeforeStage: func(p scplan.Plan, stageIdx int) error {
					for _, op := range p.Stages[stageIdx].EdgeOps {
						if _, ok := op.(*scop.ValidateIndex); ok {
							pause(beforeValidation)
							break
						}
					}
					return nil
				},
				RunBeforeBackfill: func([]scexec.BackfillProgress) error {
					pause(beforeBackfill)
					return nil
				},
			},
			SQLSchemaChanger: &sql.SchemaChangerTestingKnobs{
				RunBeforeBackfill: func() error {
					pause(beforeBackfill)
					return nil
				},
				RunBeforeIndexValidation: func() error {
					pause(beforeValidation)
					return nil
				},
			},
		},
	})
	defer srv.Stopper().Stop(ctx)
	tdb := sqlutils.MakeSQLRunner(sqlDB)
	tdb.Exec(t, `SET CLUSTER SETTING sql.defaults.experimental_implicit_column_partitioning.enabled = true`)
	tdb.Exec(t, `SET experimental_enable_implicit_column_partitioning = true`)

	const partitionedTable = `
CREATE TABLE t (
  part STRING NOT NULL,
  id INT NOT NULL,
  y INT NOT NULL,
  PRIMARY KEY (part, id)
) PARTITION ALL BY LIST (part) (
  PARTITION a VALUES IN ('a'),
  PARTITION b VALUES IN ('b')
) WITH (schema_locked = false)`
	const partitionedRows = `INSERT INTO t VALUES ('a', 1, 5), ('b', 2, 5)`

	testCases := []struct {
		name         string
		createTable  string
		insert       string
		schemaChange string
		pauseAt      pausePoint
		// legacyOnly skips the declarative schema changer, which on this branch
		// fails on these statements against an implicitly partitioned table
		// with "superfluous data in encoded value", unrelated to this test.
		legacyOnly bool
	}{
		{
			name:         "implicitly partitioned unique index",
			createTable:  partitionedTable,
			insert:       partitionedRows,
			schemaChange: `CREATE UNIQUE INDEX t_y_key ON t (y)`,
			pauseAt:      beforeValidation,
			legacyOnly:   true,
		},
		{
			name:         "implicitly partitioned unique index before backfill",
			createTable:  partitionedTable,
			insert:       partitionedRows,
			schemaChange: `CREATE UNIQUE INDEX t_y_key ON t (y)`,
			pauseAt:      beforeBackfill,
			legacyOnly:   true,
		},
		{
			name:         "implicitly partitioned unique constraint",
			createTable:  partitionedTable,
			insert:       partitionedRows,
			schemaChange: `ALTER TABLE t ADD CONSTRAINT t_y_key UNIQUE (y)`,
			pauseAt:      beforeValidation,
			legacyOnly:   true,
		},
		{
			name:         "implicitly partitioned primary key change",
			createTable:  partitionedTable,
			insert:       partitionedRows,
			schemaChange: `ALTER TABLE t ALTER PRIMARY KEY USING COLUMNS (y)`,
			pauseAt:      beforeValidation,
			legacyOnly:   true,
		},
		{
			name: "hash-sharded unique index",
			createTable: `
CREATE TABLE t (
  id INT PRIMARY KEY,
  y INT NOT NULL
) WITH (schema_locked = false)`,
			insert: `INSERT INTO t VALUES (1, 5), (2, 5)`,
			// The backfill itself rejects the duplicates.
			schemaChange: `CREATE UNIQUE INDEX t_y_key ON t (y) USING HASH`,
			pauseAt:      beforeBackfill,
		},
	}

	for _, tc := range testCases {
		for _, scMode := range []string{"on", "off"} {
			if tc.legacyOnly && scMode == "on" {
				continue
			}
			t.Run(tc.name+"/declarative_schema_changer="+scMode, func(t *testing.T) {
				tdb.Exec(t, `DROP TABLE IF EXISTS t`)
				tdb.Exec(t, tc.createTable)
				tdb.Exec(t, tc.insert)

				block.Store(int32(tc.pauseAt))
				errCh := make(chan error, 1)
				go func() {
					conn, err := sqlDB.Conn(ctx)
					if err != nil {
						errCh <- err
						return
					}
					defer func() { _ = conn.Close() }()
					if _, err := conn.ExecContext(
						ctx, `SET use_declarative_schema_changer = `+scMode,
					); err != nil {
						errCh <- err
						return
					}
					_, err = conn.ExecContext(ctx, tc.schemaChange)
					errCh <- err
				}()

				var resume chan struct{}
				select {
				case resume = <-reached:
				case err := <-errCh:
					block.Store(0)
					t.Fatalf("schema change finished before validation: %v", err)
				}
				// Resume before asserting so a failure doesn't leave the job blocked.
				distinctDuringAdd := tdb.QueryStr(t, `SELECT DISTINCT y FROM t`)
				close(resume)
				require.Regexp(t, "could not create unique constraint|duplicate key value", <-errCh)
				require.Equal(t, [][]string{{"5"}}, distinctDuringAdd)

				tdb.CheckQueryResults(t, `SELECT DISTINCT y FROM t`, [][]string{{"5"}})
			})
		}
	}
}
