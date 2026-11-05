// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sql_test

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondatapb"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/datapathutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/protoutil"
	"github.com/cockroachdb/cockroach/pkg/util/stop"
	"github.com/cockroachdb/datadriven"
	"github.com/cockroachdb/errors"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSessionMigration tests migrating a session as a data driven test.
// It supports the following directives:
// * reset: resets the connection.
// * exec: executes a SQL command
// * query: executes a SQL command and returns the output
// * dump_vars: dumps variables into a variable called with the given input.
// * compare_vars: compares two dumped variables.
// * wire_prepare: prepare a statement using the pgwire protocol.
func TestSessionMigration(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	datadriven.Walk(t, datapathutils.TestDataPath(t, "session_migration"), func(t *testing.T, path string) {
		srv := serverutils.StartServerOnly(t, base.TestServerArgs{})
		defer srv.Stopper().Stop(ctx)
		s := srv.ApplicationLayer()

		openConnFunc := func() *pgx.Conn {
			pgURL, cleanupGoDB := s.PGUrl(
				t,
				serverutils.CertsDirPrefix("StartServer"),
				serverutils.User(username.RootUser),
			)
			pgURL.Path = "defaultdb"

			config, err := pgx.ParseConfig(pgURL.String())
			require.NoError(t, err)
			config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
			conn, err := pgx.ConnectConfig(ctx, config)
			require.NoError(t, err)

			s.AppStopper().AddCloser(stop.CloserFn(func() { cleanupGoDB() }))

			return conn
		}
		dbConn := openConnFunc()
		defer func() {
			_ = dbConn.Close(ctx)
		}()
		_, err := dbConn.Exec(ctx, "CREATE USER testuser")
		require.NoError(t, err)

		openUserConnFunc := func(user string) *pgx.Conn {
			pgURL, cleanupGoDB := s.PGUrl(
				t,
				serverutils.CertsDirPrefix("StartServer"),
				serverutils.User(user),
			)
			require.NoError(t, err)
			pgURL.Path = "defaultdb"

			config, err := pgx.ParseConfig(pgURL.String())
			require.NoError(t, err)
			config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
			conn, err := pgx.ConnectConfig(ctx, config)
			require.NoError(t, err)

			s.AppStopper().AddCloser(stop.CloserFn(func() { cleanupGoDB() }))

			return conn
		}

		vars := make(map[string]string)
		datadriven.RunTest(t, path, func(t *testing.T, d *datadriven.TestData) string {
			getQuery := func() string {
				q := d.Input
				for k, v := range vars {
					q = strings.ReplaceAll(q, k, v)
				}
				return q
			}
			switch d.Cmd {
			case "reset":
				require.NoError(t, dbConn.Close(ctx))
				dbConn = openConnFunc()
				return ""
			case "user":
				require.NoError(t, dbConn.Close(ctx))
				dbConn = openUserConnFunc(d.Input)
				return ""
			case "exec":
				_, err := dbConn.Exec(ctx, getQuery())
				if err != nil {
					return err.Error()
				}
				return ""
			case "dump_vars":
				require.NotEmpty(t, d.Input, "expected table name")
				_, err := dbConn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s AS SELECT * FROM [SHOW ALL]", d.Input))
				require.NoError(t, err)
				return ""
			case "compare_vars":
				tables := strings.Split(d.Input, "\n")
				require.Len(t, tables, 2, "require 2 tables to compare against")

				q := `SELECT dump.variable, dump.value, dump2.variable, dump2.value
FROM dump
FULL OUTER JOIN dump2
ON ( dump.variable = dump2.variable )
WHERE dump.variable IS NULL OR dump2.variable IS NULL OR dump.variable != dump2.variable`
				for _, repl := range []struct {
					from string
					to   string
				}{
					{"dump2", tables[1]},
					{"dump", tables[0]},
				} {
					q = strings.ReplaceAll(q, repl.from, repl.to)
				}
				rows, err := dbConn.Query(ctx, q)
				require.NoError(t, err)
				ret, err := sqlutils.PGXRowsToDataDrivenOutput(rows)
				require.NoError(t, err)
				return ret
			case "query":
				q := d.Input
				for k, v := range vars {
					q = strings.ReplaceAll(q, k, v)
				}
				rows, err := dbConn.Query(ctx, getQuery())
				if err != nil {
					return err.Error()
				}
				ret, err := sqlutils.PGXRowsToDataDrivenOutput(rows)
				if err != nil {
					return err.Error()
				}
				return ret
			case "let":
				row := dbConn.QueryRow(ctx, getQuery())
				var v string
				require.NoError(t, row.Scan(&v))
				require.Len(t, d.CmdArgs, 1, "only one argument permitted for let")
				for _, arg := range d.CmdArgs {
					vars[arg.Key] = v
				}
				return ""
			case "wire_prepare":
				q := getQuery()
				require.Len(t, d.CmdArgs, 1, "only one argument permitted for wire_prepare")
				stmtName := d.CmdArgs[0].Key
				_, err := dbConn.Prepare(ctx, stmtName, q)
				require.NoError(t, err)
				return ""
			case "wire_exec":
				require.GreaterOrEqual(t, len(d.CmdArgs), 1, "at least one argument required for wire_exec")
				stmtName := d.CmdArgs[0].Key
				args := make([]interface{}, len(d.CmdArgs[1:]))
				for i, a := range d.CmdArgs[1:] {
					args[i] = a.Key
				}
				_, err := dbConn.Exec(ctx, stmtName, args...)
				if err != nil {
					return err.Error()
				}
				return ""
			case "wire_query":
				require.GreaterOrEqual(t, len(d.CmdArgs), 1, "at least one argument required for wire_query")
				stmtName := d.CmdArgs[0].Key
				args := make([]interface{}, len(d.CmdArgs[1:]))
				for i, a := range d.CmdArgs[1:] {
					args[i] = a.Key
				}
				rows, err := dbConn.Query(ctx, stmtName, args...)
				if err != nil {
					return err.Error()
				}
				ret, err := sqlutils.PGXRowsToDataDrivenOutput(rows)
				if err != nil {
					return err.Error()
				}
				return ret
			case "change_session_size":
				// Only the system layer can change the session size cluster
				// setting.
				query := fmt.Sprintf("SET CLUSTER SETTING sql.session_transfer.max_session_size = '%s'", d.CmdArgs[0].Key)
				_, err := srv.SystemLayer().SQLConn(t).Exec(query)
				if err != nil {
					return err.Error()
				}
				// Block until the application layer observes the change.
				testutils.SucceedsSoon(t, func() error {
					row := dbConn.QueryRow(ctx, `SHOW CLUSTER SETTING sql.session_transfer.max_session_size;`)
					var sessionSize string
					err := row.Scan(&sessionSize)
					if err != nil {
						return err
					}
					// Remove spaces to match format from the test file.
					sessionSize = strings.ReplaceAll(sessionSize, " ", "")
					if sessionSize != d.CmdArgs[0].Key {
						return errors.Newf("expected session size to be %s, got %s", d.CmdArgs[0].Key, sessionSize)
					}
					return nil
				})
				return ""

			case "error":
				var errorRE string
				for _, arg := range d.CmdArgs {
					if arg.Key == "regexp" {
						if len(arg.Vals) != 1 {
							t.Fatalf("regexp arg expects one value")
						}
						errorRE = arg.Vals[0]
					}
				}
				if errorRE == "" {
					t.Fatalf("error requires regexp arg")
				}
				_, err := dbConn.Exec(ctx, getQuery())
				if err != nil {
					if ok, err := regexp.MatchString(errorRE, err.Error()); ok {
						return ""
					} else {
						require.NoError(t, err)
					}
					t.Fatalf("error regexp didn't match: %s", err.Error())
				}
				t.Fatalf("expected error")
			}
			t.Fatalf("unknown command: %s", d.Cmd)
			return "unexpected"
		})
	})
}

// TestDeserializeSessionRejectsCraftedIsSuperuser verifies that a non-admin
// caller cannot use crdb_internal.deserialize_session to smuggle an
// IsSuperuser=true bit into their session. IsSuperuser lives in
// LocalOnlySessionData, which is copied wholesale from the payload; unlike
// UserProto/SessionUserProto (guarded by the session_user match and
// checkCanBecomeUser), IsSuperuser has no SET path and is consulted directly
// by privilege checks such as COMMIT PREPARED's owner check in
// two_phase_commit.go. deserialize_session must recompute it from sd.User()
// instead of trusting the payload.
func TestDeserializeSessionRejectsCraftedIsSuperuser(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	rootDB := sqlutils.MakeSQLRunner(s.SQLConn(t))
	rootDB.Exec(t, "CREATE USER testuser")

	pgURL, cleanup := s.PGUrl(
		t,
		serverutils.CertsDirPrefix("StartServer"),
		serverutils.User("testuser"),
	)
	defer cleanup()
	pgURL.Path = "defaultdb"

	config, err := pgx.ParseConfig(pgURL.String())
	require.NoError(t, err)
	config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(t, err)
	defer func() { _ = conn.Close(ctx) }()

	// Sanity check: testuser is not a superuser.
	var isSuperuser string
	require.NoError(t, conn.QueryRow(ctx, "SHOW is_superuser").Scan(&isSuperuser))
	require.Equal(t, "off", isSuperuser)

	// Get testuser's own session bytes as a valid starting point, then flip
	// IsSuperuser=true in the LocalOnlySessionData before re-marshaling. All
	// identity fields (session_user, user) remain "testuser", so the
	// session_user match and checkCanBecomeUser both pass.
	var rawState []byte
	require.NoError(t, conn.QueryRow(ctx, "SELECT crdb_internal.serialize_session()").Scan(&rawState))

	var m sessiondatapb.MigratableSession
	require.NoError(t, protoutil.Unmarshal(rawState, &m))
	require.False(t, m.LocalOnlySessionData.IsSuperuser, "precondition: baseline payload should not have IsSuperuser")
	m.LocalOnlySessionData.IsSuperuser = true
	craftedState, err := protoutil.Marshal(&m)
	require.NoError(t, err)

	var ok bool
	require.NoError(t, conn.QueryRow(ctx, "SELECT crdb_internal.deserialize_session($1)", craftedState).Scan(&ok))
	require.True(t, ok)

	// The fix: IsSuperuser is recomputed from sd.User() (which is testuser,
	// a non-admin), so it must be false regardless of what the payload
	// claimed. Without the fix, this returns "on".
	require.NoError(t, conn.QueryRow(ctx, "SHOW is_superuser").Scan(&isSuperuser))
	require.Equalf(t, "off", isSuperuser,
		"crafted IsSuperuser=true in deserialize_session payload leaked into session")
}

// TestSessionMigrationPreservesAllowUnsafeInternals verifies that
// allow_unsafe_internals survives session migration. The variable carries no
// privilege (any user can SET it), so deserialize_session must not reset it.
func TestSessionMigrationPreservesAllowUnsafeInternals(t *testing.T) {
	defer leaktest.AfterTest(t)()
	// The test reads the log files, which -show-logs would not create.
	defer log.ScopeWithoutShowLogs(t).Close(t)

	ctx := context.Background()
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{
		Knobs: base.TestingKnobs{
			// Test servers default UnsafeOverride to always-allow, which would
			// make the session variable irrelevant.
			SQLEvalContext: &eval.TestingKnobs{
				UnsafeOverride: func() *bool { return nil },
			},
		},
	})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	rootDB := sqlutils.MakeSQLRunner(s.SQLConn(t))
	rootDB.Exec(t, "CREATE USER testuser")

	pgURL, cleanup := s.PGUrl(
		t,
		serverutils.CertsDirPrefix("StartServer"),
		serverutils.User("testuser"),
	)
	defer cleanup()
	pgURL.Path = "defaultdb"

	connect := func() *pgx.Conn {
		config, err := pgx.ParseConfig(pgURL.String())
		require.NoError(t, err)
		config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
		conn, err := pgx.ConnectConfig(ctx, config)
		require.NoError(t, err)
		return conn
	}

	src := connect()
	defer func() { _ = src.Close(ctx) }()
	_, err := src.Exec(ctx, "SET allow_unsafe_internals = true")
	require.NoError(t, err)
	_, err = src.Exec(ctx, "PREPARE p AS SELECT count(*) > 0 AS migrated FROM crdb_internal.tables")
	require.NoError(t, err)
	var state []byte
	require.NoError(t, src.QueryRow(ctx, "SELECT crdb_internal.serialize_session()").Scan(&state))

	// Confirm the restriction is enforced before migration, so that the checks
	// below fail if anything else turns it off.
	dst := connect()
	defer func() { _ = dst.Close(ctx) }()
	var val string
	require.NoError(t, dst.QueryRow(ctx, "SHOW allow_unsafe_internals").Scan(&val))
	require.Equal(t, "off", val)
	_, err = dst.Exec(ctx, "SELECT count(*) > 0 AS before_migration FROM crdb_internal.tables")
	require.ErrorContains(t, err, "Access to crdb_internal and system is restricted")

	var ok bool
	require.NoError(t, dst.QueryRow(ctx, "SELECT crdb_internal.deserialize_session($1)", state).Scan(&ok))
	require.True(t, ok)

	// A failed re-prepare during migration is only logged, and the statement is
	// prepared again at EXECUTE, so check the log as well as EXECUTE.
	log.FlushFiles()
	entries, err := log.FetchEntriesFromFiles(0, math.MaxInt64, 10,
		regexp.MustCompile(`could not prepare statement during session migration`),
		log.WithMarkedSensitiveData)
	require.NoError(t, err)
	assert.Empty(t, entries)

	// Use assert so that each symptom is reported independently.
	assert.NoError(t, dst.QueryRow(ctx, "SHOW allow_unsafe_internals").Scan(&val))
	assert.Equal(t, "on", val)
	assert.NoError(t, dst.QueryRow(ctx, "EXECUTE p").Scan(&ok))
	assert.NoError(t, dst.QueryRow(ctx,
		"SELECT count(*) > 0 AS after_migration FROM crdb_internal.tables").Scan(&ok))
}
