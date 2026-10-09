// Copyright 2023 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sctest

import (
	"context"
	gosql "database/sql"
	"flag"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/clusterversion"
	"github.com/cockroachdb/cockroach/pkg/sql/parser"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scbackup"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scexec"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scop"
	"github.com/cockroachdb/cockroach/pkg/sql/schemachanger/scplan"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondata"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/syncutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// BackupSuccess tests that the schema changer can handle being backed up
// any time during a successful schema change.
func BackupSuccess(t *testing.T, path string, factory TestServerFactory) {
	// These tests are expensive.
	skip.UnderStress(t)
	skip.UnderRace(t)
	skip.UnderDeadlock(t)

	cumulativeTestForEachPostCommitStage(t, path, factory, func(t *testing.T, cs CumulativeTestCaseSpec) {
		backupSuccess(t, factory, cs)
	})
}

// BackupRollbacks tests that the schema changer can handle being backed up
// any time during any rollback of a failed schema change.
func BackupRollbacks(t *testing.T, path string, factory TestServerFactory) {
	// These tests are expensive.
	skip.UnderStress(t)
	skip.UnderRace(t)
	skip.UnderDeadlock(t)
	// These tests are only marginally more useful than BackupSuccess
	// and at least as expensive to run.
	skip.UnderShort(t)

	cumulativeTestForEachPostCommitStage(t, path, factory, func(t *testing.T, cs CumulativeTestCaseSpec) {
		backupRollbacks(t, factory, cs)
	})
}

// BackupSuccessMixedVersion is like BackupSuccess but in a mixed-version
// cluster which is upgraded prior to restoring the backups.
func BackupSuccessMixedVersion(t *testing.T, path string, factory TestServerFactory) {
	// These tests are expensive.
	skip.UnderStress(t)
	skip.UnderRace(t)
	skip.UnderDeadlock(t)
	// These tests are only marginally more useful than BackupSuccess
	// and at least as expensive to run.
	skip.UnderShort(t)

	factory = factory.WithMixedVersion()
	cumulativeTestForEachPostCommitStage(t, path, factory, func(t *testing.T, cs CumulativeTestCaseSpec) {
		backupSuccess(t, factory, cs)
	})
}

// BackupRollbacksMixedVersion is like BackupRollbacks but in a mixed-version
// cluster which is upgraded prior to restoring the backups.
func BackupRollbacksMixedVersion(t *testing.T, path string, factory TestServerFactory) {
	// These tests are expensive.
	skip.UnderStress(t)
	skip.UnderRace(t)
	skip.UnderDeadlock(t)
	// These tests are only marginally more useful than BackupSuccess
	// and at least as expensive to run.
	skip.UnderShort(t)

	factory = factory.WithMixedVersion()
	cumulativeTestForEachPostCommitStage(t, path, factory, func(t *testing.T, cs CumulativeTestCaseSpec) {
		backupRollbacks(t, factory, cs)
	})
}

// runAllBackups runs all the backup tests, disabling the random skipping.
var runAllBackups = flag.Bool(
	"run-all-backups", false,
	"if true, run all backups instead of a random subset",
)

const skipRate = .5

func maybeRandomlySkip(t *testing.T) {
	if !*runAllBackups && rand.Float64() < skipRate {
		skip.IgnoreLint(t, "skipping due to randomness")
	}
}

func backupSuccess(t *testing.T, factory TestServerFactory, cs CumulativeTestCaseSpec) {
	maybeRandomlySkip(t)
	// Skip comparing outputs, if there are any newly created objects, since
	// in transactional cases these may not exist within the image. We include
	// all relations and types since those are excluded in Adding state from
	// being restored. For functions this logic does not apply and they are always
	// backed up.
	skipOutputComparison := false
	skipTags := map[string]struct{}{
		"CREATE TABLE":    {},
		"CREATE SEQUENCE": {},
		"CREATE VIEW":     {},
		"CREATE TYPE":     {},
		"CREATE SCHEMA":   {},
		"CREATE DATABASE": {},
		"CREATE FUNCTION": {},
	}
	for _, stmt := range cs.Stmts {
		if _, found := skipTags[stmt.AST.StatementTag()]; found && len(cs.Stmts) > 1 {
			t.Logf("Skipping comparison of state after schema changes because new "+
				"objects are being created, which may not be persisted %s\n", stmt.AST.String())
			skipOutputComparison = true
		}
	}
	ctx := context.Background()
	url := fmt.Sprintf("userfile://backups.public.userfiles_$user/data_%s_%d",
		cs.Phase, cs.StageOrdinal)
	var dbForBackup atomic.Pointer[gosql.DB]
	// backupAsOf is the AS OF SYSTEM TIME timestamp of the backup, set by the
	// BeforeStage hook when it takes the backup.
	var backupAsOf atomic.Pointer[string]
	pe := MakePlanExplainer()
	knobs := &scexec.TestingKnobs{
		// Back up the database exactly once when reaching the stage prescribed
		// by the test case specification.
		BeforeStage: func(p scplan.Plan, stageIdx int) error {
			// Collect EXPLAIN (DDL) diagram for debug purposes.
			if err := pe.MaybeUpdateWithPlan(p); err != nil {
				return err
			}
			// Since this callback is also active during post-RESTORE
			// schema changes, we have to be careful to exit early in those cases.
			if dbForBackup.Load() == nil {
				return nil
			}
			if s := p.Stages[stageIdx]; s.Phase == cs.Phase && s.Ordinal == cs.StageOrdinal {
				// Perform the backup at an explicit timestamp, so that the row counts
				// it holds can be read back later.
				defer dbForBackup.Store(nil)
				db := dbForBackup.Load()
				var asOf string
				if err := db.QueryRow(
					"SELECT cluster_logical_timestamp()::STRING",
				).Scan(&asOf); err != nil {
					return err
				}
				backupStmt := fmt.Sprintf("BACKUP DATABASE %s INTO '%s' AS OF SYSTEM TIME '%s'",
					cs.DatabaseName, url, asOf)
				if _, err := db.Exec(backupStmt); err != nil {
					return err
				}
				backupAsOf.Store(&asOf)
				return nil
			}
			return nil
		},
	}
	runfn := func(_ serverutils.TestServerInterface, db *gosql.DB) {
		dbForBackup.Store(db)
		tdb := sqlutils.MakeSQLRunner(db)

		// Setup the test cluster.
		tdb.Exec(t, "CREATE DATABASE backups")
		require.NoError(t, setupSchemaChange(ctx, t, cs.CumulativeTestSpec, db))

		// Fetch the state of the cluster before the schema change kicks off.
		tdb.Exec(t, fmt.Sprintf("USE %q", cs.DatabaseName))
		before := parserRoundTrip(t, tdb.QueryStr(t, fetchDescriptorStateQuery))

		// Kick off the schema change and perform the backup via the BeforeStage hook.
		require.NoError(t, executeSchemaChangeTxn(ctx, t, cs.CumulativeTestSpec, db))
		require.Nil(t, dbForBackup.Load())
		require.True(t, hasLatestSchemaChangeSucceeded(t, tdb))

		// Fetch the state of the cluster after the schema change succeeds.
		tdb.Exec(t, fmt.Sprintf("USE %q", cs.DatabaseName))
		after := parserRoundTrip(t, tdb.QueryStr(t, fetchDescriptorStateQuery))

		asOf := backupAsOf.Load()
		require.NotNil(t, asOf, "backup was not taken")
		b := backupRestoreOutcome{
			url:                     url,
			maySucceed:              true,
			expectedOnSuccess:       after,
			skipComparisonOnSuccess: skipOutputComparison,
			mayRollback:             false,
			expectedOnRollback:      before,
			rowCounts:               captureBackupTimeRowCounts(t, tdb, cs.DatabaseName, *asOf),
		}

		// Upgrade the cluster if applicable.
		tdb.Exec(t, "SET CLUSTER SETTING VERSION = $1", clusterversion.Latest.String())

		// Restore the backup of the database taken mid-successful-schema-change
		// in various ways, check that it ends up in the same state as present.
		exerciseBackupRestore(t, tdb, cs, b, pe)
	}
	factory.WithSchemaChangerKnobs(knobs).Run(ctx, t, runfn)
}

func backupRollbacks(t *testing.T, factory TestServerFactory, cs CumulativeTestCaseSpec) {
	if cs.Phase != scop.PostCommitPhase {
		return
	}
	maybeRandomlySkip(t)
	ctx := context.Background()
	var mu struct {
		syncutil.Mutex
		urls        []string
		urlsSamples map[string]struct{}
	}
	mu.urlsSamples = make(map[string]struct{})
	var dbForBackup atomic.Pointer[gosql.DB]
	pe := MakePlanExplainer()
	knobs := &scexec.TestingKnobs{
		// Inject an error when reaching the stage prescribed by the test case
		// specification. This will trigger a rollback.
		// Before each stage during the rollback, back up the database.
		BeforeStage: func(p scplan.Plan, stageIdx int) error {
			// Collect EXPLAIN (DDL) diagram for debug purposes.
			if err := pe.MaybeUpdateWithPlan(p); err != nil {
				return err
			}
			// Since this callback is also active during post-RESTORE
			// schema changes, we have to be careful to exit early in those cases.
			if dbForBackup.Load() == nil {
				return nil
			}
			if p.InRollback {
				// Discard the first backup, which is going to be the backup taken
				// right at the very beginning of the rollback. Due to various quirks,
				// the declarative schema changer state in that backup is going to be
				// exactly the same as the state pre-rollback.
				//
				// This doesn't matter in production, as whichever error triggered the
				// rollback in the first place will simply manifest itself again during
				// the post-RESTORE schema change and roll it back.
				if stageIdx == 0 {
					return nil
				}
				url := fmt.Sprintf("userfile://backups.public.userfiles_$user/data_%s_%d_%d",
					cs.Phase, cs.StageOrdinal, stageIdx)
				mu.Lock()
				defer mu.Unlock()
				// De-duplicated URLs that occur due to retries.
				if _, ok := mu.urlsSamples[url]; ok {
					return nil
				}
				mu.urlsSamples[url] = struct{}{}
				mu.urls = append(mu.urls, url)
				backupStmt := fmt.Sprintf("BACKUP DATABASE %s INTO '%s'", cs.DatabaseName, url)
				_, err := dbForBackup.Load().Exec(backupStmt)
				return err
			}
			if s := p.Stages[stageIdx]; s.Phase == cs.Phase && s.Ordinal == cs.StageOrdinal {
				return errors.Newf("boom %d", cs.StageOrdinal)
			}
			return nil
		},
	}
	runfn := func(_ serverutils.TestServerInterface, db *gosql.DB) {
		dbForBackup.Store(db)
		tdb := sqlutils.MakeSQLRunner(db)

		// Setup the test cluster.
		tdb.Exec(t, "CREATE DATABASE backups")
		require.NoError(t, setupSchemaChange(ctx, t, cs.CumulativeTestSpec, db))

		// Fetch the state of the cluster before the schema change kicks off.
		tdb.Exec(t, fmt.Sprintf("USE %q", cs.DatabaseName))
		expected := parserRoundTrip(t, tdb.QueryStr(t, fetchDescriptorStateQuery))

		// Kick off the schema change, fail it at the prescribed stage,
		// and perform the backups during the rollback via the BeforeStage hook.
		require.Regexp(t, fmt.Sprintf("boom %d", cs.StageOrdinal),
			executeSchemaChangeTxn(ctx, t, cs.CumulativeTestSpec, db))
		waitForSchemaChangesToFinish(t, tdb)
		dbForBackup.Store(nil)

		// Fetch the state of the cluster after the schema change rolls back.
		require.False(t, hasLatestSchemaChangeSucceeded(t, tdb))
		postRollback := parserRoundTrip(t, tdb.QueryStr(t, fetchDescriptorStateQuery))

		// Check that it's the same as before the schema change was attempted.
		require.Equal(t, expected, postRollback, "rolled back schema change should be no-op")

		// Restore the backups of the database taken mid-rolled-back-schema-change
		// in various ways, check that they end up in the same state as present.
		urls := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string{}, mu.urls...)
		}()
		for i, url := range urls {
			b := backupRestoreOutcome{
				url:                url,
				mayRollback:        true,
				expectedOnRollback: postRollback,
			}
			name := fmt.Sprintf("post_%d_rollback_stages_exec", i+1)
			t.Run(name, func(t *testing.T) {
				exerciseBackupRestore(t, tdb, cs, b, pe)
			})
		}
	}
	factory.WithSchemaChangerKnobs(knobs).Run(ctx, t, runfn)
}

// captureBackupTimeRowCounts returns the row count of each table in dbName as
// of asOf. Keys are SQL-quoted schema.table names. It leaves tdb using dbName.
func captureBackupTimeRowCounts(
	t *testing.T, tdb *sqlutils.SQLRunner, dbName string, asOf string,
) map[string]int {
	tdb.Exec(t, fmt.Sprintf("USE %q", dbName))
	rowCounts := make(map[string]int)
	for _, row := range tdb.QueryStr(t, fmt.Sprintf(`
		SELECT table_schema, table_name FROM %s.information_schema.tables
		AS OF SYSTEM TIME '%s' WHERE table_type = 'BASE TABLE'
		AND table_schema NOT IN ('crdb_internal', 'information_schema', 'pg_catalog', 'pg_extension')`,
		tree.NameString(dbName), asOf)) {
		table := tree.NameString(row[0]) + "." + tree.NameString(row[1])
		var n int
		tdb.QueryRow(t, fmt.Sprintf(
			`SELECT count(*) FROM %s.%s AS OF SYSTEM TIME '%s'`,
			tree.NameString(dbName), table, asOf,
		)).Scan(&n)
		rowCounts[table] = n
	}
	return rowCounts
}

type backupRestoreOutcome struct {
	url                                   string
	maySucceed, mayRollback               bool
	expectedOnSuccess, expectedOnRollback [][]string
	skipComparisonOnSuccess               bool
	// rowCounts maps each table visible at backup time to its row count at
	// backup time. When set, full restores must reproduce these counts in each
	// table and in each of its indexes.
	rowCounts map[string]int
}

func exerciseBackupRestore(
	t *testing.T,
	tdb *sqlutils.SQLRunner,
	cs CumulativeTestCaseSpec,
	b backupRestoreOutcome,
	pe PlanExplainer,
) {
	// Get backup contents.
	const showQ = `
			SELECT parent_schema_name, object_name, object_type 
			FROM [SHOW BACKUP FROM LATEST IN $2]
			WHERE database_name = $1`
	backupContents := tdb.QueryStr(t, showQ, cs.DatabaseName, b.url)

	// Backups can be exercised in various flavors:
	// 1. RESTORE DATABASE
	// 2. RESTORE DATABASE WITH schema_only
	// 3. RESTORE TABLE tbl1, tbl2, ..., tblN
	// We then assert that the restored database should correctly finish
	// the ongoing schema change job when the backup was taken, and
	// reaches the expected state as if the backup/restore had not happened
	// at all.
	type restoreFlavor string
	const (
		restoreDatabase               restoreFlavor = "restore_database"
		restoreDatabaseWithSchemaOnly restoreFlavor = "restore_database_with_schema_only"
		restoreAllTablesInDatabase    restoreFlavor = "restore_all_tables_in_database"
		// TODO (xiang): Add here the fourth flavor that restores
		// only a subset, maybe randomly chosen, of all tables with
		// `RESTORE TABLE`. Currently, it's blocked by issue #87518.
		// We will need to change what the expected output will be
		// in this case, since it will no longer be simply `before`
		// and `after`.
	)

	type restoreCase struct {
		restoreFlavor
		stmt string
	}

	var allRestoreCases = []restoreCase{
		{
			restoreFlavor: restoreDatabaseWithSchemaOnly,
			stmt: fmt.Sprintf("RESTORE DATABASE %q FROM LATEST IN '%s' WITH schema_only",
				cs.DatabaseName, b.url),
		},
		{
			restoreFlavor: restoreDatabase,
			stmt: fmt.Sprintf("RESTORE DATABASE %q FROM LATEST IN '%s'",
				cs.DatabaseName, b.url),
		},
	}

	// Determine which tables to restore when restoring tables only.
	{
		var tablesToRestore []string
	Loop:
		for _, row := range backupContents {
			switch row[2] {
			case "table":
				fqn := fmt.Sprintf("%s.%s.%s", cs.DatabaseName, row[0], row[1])
				tablesToRestore = append(tablesToRestore, fqn)
			case "schema":
				if row[1] != "public" {
					tablesToRestore = nil
					break Loop
				}
			}
		}
		if len(tablesToRestore) > 0 {
			allRestoreCases = append(allRestoreCases, restoreCase{
				restoreFlavor: restoreAllTablesInDatabase,
				stmt: fmt.Sprintf("RESTORE TABLE %s FROM LATEST IN '%s' WITH "+
					"skip_missing_sequences, skip_missing_udfs", strings.Join(tablesToRestore, ","), b.url),
			})
		}
	}

	for _, rc := range allRestoreCases {
		t.Run(string(rc.restoreFlavor), func(t *testing.T) {
			if rc.restoreFlavor != restoreDatabaseWithSchemaOnly {
				// Testing any of the other flavors in addition to this one is only
				// of marginal increased usefulness.
				skip.UnderShort(t)
			}

			// Set up prior to RESTORE.
			tdb.Exec(t, "SET use_declarative_schema_changer = 'off'")
			tdb.Exec(t, fmt.Sprintf("DROP DATABASE IF EXISTS %q CASCADE", cs.DatabaseName))
			if rc.restoreFlavor == restoreAllTablesInDatabase {
				// Database must be created explicitly pre-RESTORE in this case.
				tdb.Exec(t, cs.CreateDatabaseStmt)
			}

			// Store the highest job ID, so we know which jobs are relevant.
			tdb.Exec(t, "USE system")
			jobID := tdb.QueryRow(t, "SELECT COALESCE(max(job_id), 0) FROM [SHOW JOBS]")
			var maxJobID int64
			jobID.Scan(&maxJobID)

			// RESTORE.
			pe.RequestPlan()
			tdb.Exec(t, rc.stmt)
			waitForSchemaChangesToFinish(t, tdb)

			// A restored job that depends on index data RESTORE does not bring back
			// is settled to the state at backup time, which matches neither the
			// success nor the rollback expectation. A settled job runs as a rollback,
			// so it must end as failed, leave no schema changer state behind, and
			// leave no invalid descriptors. Otherwise, the status of the jobs selects
			// the success or rollback expectation below.
			succeeded, jobExists, anySettled := true, false, false
			for _, j := range tdb.QueryStr(t, `
				SELECT job_id, status, description, error FROM [SHOW JOBS]
				WHERE job_type = 'NEW SCHEMA CHANGE' AND job_id > $1`, maxJobID) {
				jobExists = true
				succeeded = succeeded && j[1] == "succeeded"
				if scbackup.IsSettledJobDescription(j[2]) {
					anySettled = true
					require.Equalf(t, "failed", j[1],
						"settled post-RESTORE schema change job %s did not finish its rollback: %s",
						j[0], j[3])
				}
			}
			if anySettled {
				require.Empty(t, tdb.QueryStr(t, `
					WITH db AS (
						SELECT id FROM system.namespace WHERE "parentID" = 0 AND name = $1
					)
					SELECT id FROM (
						SELECT id, crdb_internal.pb_to_json('cockroach.sql.sqlbase.Descriptor', descriptor) AS d
						FROM system.descriptor
						WHERE id IN (SELECT id FROM db)
							OR id IN (SELECT id FROM system.namespace WHERE "parentID" = (SELECT id FROM db))
					)
					WHERE COALESCE(d->'table', d->'type', d->'schema', d->'database')
						->'declarativeSchemaChangerState' IS NOT NULL`, cs.DatabaseName),
					"descriptors still hold schema changer state after a settled restore")
				tdb.CheckQueryResults(t, fmt.Sprintf(
					`SELECT count(*) FROM %q.crdb_internal.invalid_objects`, cs.DatabaseName),
					[][]string{{"0"}})
				if rc.restoreFlavor != restoreDatabaseWithSchemaOnly {
					checkRestoredRowCounts(t, tdb, cs.DatabaseName, b.rowCounts)
				}
				t.Log("post-RESTORE schema change was settled to the state at backup time; " +
					"skipping comparison")
				tdb.Exec(t, fmt.Sprintf("DROP DATABASE %q CASCADE", cs.DatabaseName))
				return
			}

			// Collect the end state following the post-RESTORE schema change.
			tdb.Exec(t, fmt.Sprintf("USE %q", cs.DatabaseName))
			actual := parserRoundTrip(t, tdb.QueryStr(t, fetchDescriptorStateQuery))
			tdb.CheckQueryResults(t, `SELECT count(*) FROM crdb_internal.invalid_objects`,
				[][]string{{"0"}})

			// Define expectations based on outcome.
			var expected [][]string
			skipComparison := false
			// If the only thing left is to clean up then this restore may have no
			// job.
			if (succeeded && jobExists) || (b.maySucceed && !jobExists) {
				expected = b.expectedOnSuccess
				skipComparison = b.skipComparisonOnSuccess
				if !b.maySucceed {
					t.Fatal("post-RESTORE schema change was expected to not succeed")
				}
			} else {
				expected = b.expectedOnRollback
				if !b.mayRollback {
					t.Fatal("post-RESTORE schema change was expected to succeed")
				}
			}

			// Handle special case of RESTORE TABLE: UDFs are not restored, so the
			// expected state is stripped of them and of references to them.
			if rc.restoreFlavor == restoreAllTablesInDatabase {
				expected = withoutUDFs(t, expected)
			}

			// Check expectations.
			if !skipComparison {
				require.Equalf(t, expected, actual,
					"backup contents:\nparent_schema_name,object_name,object_type\n%s\n%s",
					sqlutils.MatrixToStr(backupContents), pe.GetExplain())
			} else {
				t.Log("Skipping comparison of SQL afterwards as requested.")
			}

			if rc.restoreFlavor != restoreDatabaseWithSchemaOnly {
				checkRestoredRowCounts(t, tdb, cs.DatabaseName, b.rowCounts)
			}

			// Clean up.
			tdb.Exec(t, fmt.Sprintf("DROP DATABASE %q CASCADE", cs.DatabaseName))
		})
	}
}

// checkRestoredRowCounts verifies that each table in rowCounts, and each of its
// indexes, holds the backup-time row count. It applies only to restores that
// bring back data. Partial and inverted indexes don't hold an entry per row,
// and vector indexes can't be scanned, so they are not counted.
func checkRestoredRowCounts(
	t *testing.T, tdb *sqlutils.SQLRunner, dbName string, rowCounts map[string]int,
) {
	for table, expectedRows := range rowCounts {
		qualified := fmt.Sprintf("%s.%s", tree.NameString(dbName), table)
		var n int
		tdb.QueryRow(t, fmt.Sprintf(`SELECT count(*) FROM %s`, qualified)).Scan(&n)
		require.Equalf(t, expectedRows, n, "row count of %s", table)
		for _, idx := range tdb.QueryStr(t, `
			SELECT index_name FROM crdb_internal.table_indexes
			WHERE descriptor_id = $1::REGCLASS::INT8 AND NOT is_inverted
			AND create_statement NOT LIKE '% WHERE %'
			AND create_statement NOT LIKE '%VECTOR INDEX%'`, qualified) {
			var c int
			tdb.QueryRow(t, fmt.Sprintf(`SELECT count(*) FROM %s@{FORCE_INDEX=%s}`,
				qualified, tree.NameString(idx[0]))).Scan(&c)
			require.Equalf(t, n, c, "row count of index %s of %s", idx[0], table)
		}
	}
}

// withoutUDFs returns a copy of the descriptor state in rows without its
// routines and without table definitions that reference them.
func withoutUDFs(t *testing.T, rows [][]string) [][]string {
	out := make([][]string, 0, len(rows))
	for _, r := range rows {
		stmt, err := parser.ParseOne(r[0])
		require.NoError(t, err)
		if _, ok := stmt.AST.(*tree.CreateRoutine); ok {
			continue
		}
		if c, ok := stmt.AST.(*tree.CreateTable); ok {
			require.NoError(t, removeDefsDependOnUDFs(c))
		}
		out = append(out, []string{tree.AsString(stmt.AST)})
	}
	return out
}

func parserRoundTrip(t *testing.T, in [][]string) (out [][]string) {
	out = make([][]string, len(in))
	for i, s := range in {
		require.Equal(t, 1, len(s))
		stmt, err := parser.ParseOne(s[0])
		require.NoError(t, err)
		out[i] = make([]string, len(s))
		out[i] = []string{tree.AsString(stmt.AST)}
	}
	return out
}

func removeDefsDependOnUDFs(n *tree.CreateTable) error {
	var newDefs tree.TableDefs
	for _, def := range n.Defs {
		switch d := def.(type) {
		case *tree.CheckConstraintTableDef:
			if usesUDF, err := containsUDF(d.Expr); err != nil {
				return err
			} else if usesUDF {
				continue
			}
		case *tree.ColumnTableDef:
			if d.DefaultExpr.Expr != nil {
				if usesUDF, err := containsUDF(d.DefaultExpr.Expr); err != nil {
					return err
				} else if usesUDF {
					d.DefaultExpr = struct {
						Expr           tree.Expr
						ConstraintName tree.Name
					}{}
				}
			}
		}
		newDefs = append(newDefs, def)
	}
	n.Defs = newDefs
	return nil
}

func containsUDF(expr tree.Expr) (bool, error) {
	var foundUDF bool
	_, err := tree.SimpleVisit(expr, func(expr tree.Expr) (recurse bool, newExpr tree.Expr, _ error) {
		if fe, ok := expr.(*tree.FuncExpr); ok {
			ref := fe.Func.FunctionReference.(*tree.UnresolvedName)
			fn, err := ref.ToRoutineName()
			if err != nil {
				return false, nil, err
			}
			fd, err := tree.GetBuiltinFuncDefinition(fn, &sessiondata.DefaultSearchPath)
			if err != nil {
				return false, nil, err
			}
			if fd == nil {
				foundUDF = true
			}
		}
		return true, expr, nil
	})
	if err != nil {
		return false, err
	}
	return foundUDF, nil
}
