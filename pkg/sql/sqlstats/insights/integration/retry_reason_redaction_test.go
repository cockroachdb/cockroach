// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package integration

import (
	"bytes"
	"context"
	gosql "database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/kv/kvpb"
	"github.com/cockroachdb/cockroach/pkg/kv/kvserver"
	"github.com/cockroachdb/cockroach/pkg/kv/kvserver/kvserverbase"
	"github.com/cockroachdb/cockroach/pkg/sql/sqlstats/insights"
	"github.com/cockroachdb/cockroach/pkg/sql/tests"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/sqlutils"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/redact"
	"github.com/stretchr/testify/require"
)

// TestRetryReasonRedaction verifies that the SQL surfaces that expose the
// automatic-retry reason honor VIEWACTIVITYREDACTED. The reason is the text of
// the retryable error behind the most recent automatic retry, so it can quote
// the conflicting KV key, whose encoded primary-key values are customer data.
//
// A KV eval filter fails one request on the test row's key with a retryable
// error that names the key, so the SQL gateway retries the statement and
// records a reason such as:
//
//	TransactionRetryWithProtoRefreshError: TransactionRetryError: retry txn
//	(RETRY_REASON_UNKNOWN - injected conflict on key /Table/104/1/"c9secretkey"/0):
//	"sql txn" meta={id=a0f8aeb3 key=/Table/104/1/"c9secretkey"/0 ...} ...
//
// The key appears twice: once in the error's message and once as the anchor
// key in the transaction metadata that KV retry errors carry, so a reason can
// leak a key even when the error's own message names none.
//
// Admins and VIEWACTIVITY holders must see the reason in full, without
// redaction markers. Non-admin VIEWACTIVITYREDACTED holders, however the
// privilege reached them, must not see the key's values but should still see
// the redaction-safe remainder (/Table/104/1/‹×›/0), as they already do for
// the adjacent error columns.
func TestRetryReasonRedaction(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()

	// secret is the primary key of the row the retried statements update. Its
	// bytes appear verbatim in the row's encoded key, which is how the filter
	// recognizes the requests to fail.
	const secret = "c9secretkey"
	// safeMsg is the safe text of the injected error, visible to every viewer.
	const safeMsg = "injected conflict on key"

	var injectRetry atomic.Bool
	var cmdFilters tests.CommandFilters
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{
		Knobs: base.TestingKnobs{
			Store: &kvserver.StoreTestingKnobs{
				EvalKnobs: kvserverbase.BatchEvalTestingKnobs{
					TestingEvalFilter: cmdFilters.RunFilters,
				},
			},
		},
	})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	cmdFilters.AppendFilter(func(args kvserverbase.FilterArgs) *kvpb.Error {
		// Only transactional requests may use up the injection. Some
		// non-transactional requests also carry the secret in their keys and
		// their errors cause no SQL retry: a range lookup scans meta2 from the
		// row's key, and an earlier transaction's intents on the row are
		// resolved asynchronously.
		key := args.Req.Header().Key
		if args.Hdr.Txn == nil || !bytes.Contains(key, []byte(secret)) ||
			!injectRetry.CompareAndSwap(true, false) {
			return nil
		}
		// RETRY_REASON_UNKNOWN can't be resolved by a KV-level refresh, so the
		// error reaches the SQL gateway, which retries the statement.
		return kvpb.NewErrorWithTxn(kvpb.NewTransactionRetryError(
			kvpb.RETRY_REASON_UNKNOWN, redact.Sprintf(safeMsg+" %s", key),
		), args.Hdr.Txn)
	}, false /* idempotent */)

	// Every statement is slow enough to be an insight, so the retried one is
	// recorded without being slowed down.
	sv := &s.ClusterSettings().SV
	insights.LatencyThreshold.Override(ctx, sv, time.Nanosecond)

	// connect returns a runner on a single connection, so session settings
	// stick. The insights tables are unsupported crdb_internal tables, which
	// non-admins may only read with allow_unsafe_internals.
	connect := func(t *testing.T, opts ...serverutils.SQLConnOption) *sqlutils.SQLRunner {
		t.Helper()
		conn := s.SQLConn(t, opts...)
		conn.SetMaxOpenConns(1)
		db := sqlutils.MakeSQLRunner(conn)
		db.Exec(t, "SET allow_unsafe_internals = true")
		return db
	}
	root := connect(t)
	root.Exec(t, "CREATE TABLE t (k STRING PRIMARY KEY, v INT)")
	root.Exec(t, "INSERT INTO t VALUES ($1, 0)", secret)
	updateStmt := fmt.Sprintf("UPDATE t SET v = v + 1 WHERE k = '%s'", secret)

	// Each viewer reaches its privileges a different way. VIEWACTIVITYREDACTED
	// takes precedence over VIEWACTIVITY, and admins are never redacted.
	type viewer struct {
		name     string
		db       *sqlutils.SQLRunner
		redacted bool
	}
	const password = "pw"
	makeViewer := func(user string, redacted bool, grants ...string) viewer {
		root.Exec(t, fmt.Sprintf("CREATE USER %s WITH PASSWORD '%s'", user, password))
		for _, grant := range grants {
			root.Exec(t, fmt.Sprintf(grant, user))
		}
		// Password auth because the test server only ships client certs for a
		// fixed set of usernames.
		return viewer{name: user, redacted: redacted, db: connect(t,
			serverutils.UserPassword(user, password),
			serverutils.ClientCerts(false),
		)}
	}
	root.Exec(t, "CREATE ROLE redacted_role")
	root.Exec(t, "GRANT SYSTEM VIEWACTIVITYREDACTED TO redacted_role")
	viewers := []viewer{
		{name: "root", db: root},
		makeViewer("va", false /* redacted */, "GRANT SYSTEM VIEWACTIVITY TO %s"),
		makeViewer("var_direct", true /* redacted */, "GRANT SYSTEM VIEWACTIVITYREDACTED TO %s"),
		makeViewer("var_inherited", true /* redacted */, "GRANT redacted_role TO %s"),
		makeViewer("var_role_option", true /* redacted */, "ALTER USER %s WITH VIEWACTIVITYREDACTED"),
		makeViewer(
			"va_and_var", true /* redacted */, "GRANT SYSTEM VIEWACTIVITY TO %s",
			"GRANT SYSTEM VIEWACTIVITYREDACTED TO %s",
		),
	}

	type surface struct {
		name  string
		query string // takes the application name as $1
		// markers is set when the surface shows unredacted viewers the reason
		// with its redaction markers.
		markers bool
	}

	// checkSurfaces reads each surface's retry reasons for appName as every
	// viewer. Unredacted viewers double as the positive control that a retry
	// naming the secret was captured at all. Insights are ingested
	// asynchronously, so root's reads are retried until a reason appears. Every
	// viewer then reads once, so that one shown NULL or an empty reason fails at
	// once instead of timing out.
	checkSurfaces := func(t *testing.T, appName string, surfaces []surface) {
		for _, sf := range surfaces {
			t.Run(sf.name, func(t *testing.T) {
				testutils.SucceedsSoon(t, func() error {
					reasons, err := readReasons(ctx, root.DB, sf.query, appName)
					if err != nil {
						return err
					}
					if len(reasons) == 0 {
						return errors.New("no retry reason recorded yet")
					}
					return nil
				})
				for _, v := range viewers {
					t.Run(v.name, func(t *testing.T) {
						reasons, err := readReasons(ctx, v.db.DB, sf.query, appName)
						require.NoError(t, err)
						require.NotEmpty(t, reasons, "root sees a retry reason that %s does not", v.name)
						for _, reason := range reasons {
							require.Contains(t, reason, safeMsg)
							if v.redacted {
								require.NotContains(t, reason, secret)
								require.Contains(t, reason, "‹×›")
							} else if sf.markers {
								require.Regexp(t, "‹[^›]*"+secret+"[^›]*›", reason)
							} else {
								require.Contains(t, reason, secret)
								require.NotContains(t, reason, "‹")
							}
						}
					})
				}
			})
		}
	}

	t.Run("execution insights", func(t *testing.T) {
		const appName = "retry_reason_insight"
		session := connect(t)
		session.Exec(t, "SET application_name = $1", appName)
		injectRetry.Store(true)
		session.Exec(t, updateStmt)
		require.False(t, injectRetry.Load(), "the retry was not injected")

		tables := []string{
			"crdb_internal.cluster_execution_insights",
			"crdb_internal.node_execution_insights",
			"crdb_internal.cluster_txn_execution_insights",
			"crdb_internal.node_txn_execution_insights",
		}
		var surfaces []surface
		for _, table := range tables {
			surfaces = append(surfaces, surface{name: table, query: fmt.Sprintf(
				`SELECT last_retry_reason FROM %s WHERE app_name = $1`, table)})
		}
		checkSurfaces(t, appName, surfaces)

		// Redaction-aware consumers read the reason with its markers and
		// redact it themselves.
		t.Run("last_retry_reason_redactable", func(t *testing.T) {
			var surfaces []surface
			for _, table := range tables {
				surfaces = append(surfaces, surface{name: table, markers: true, query: fmt.Sprintf(
					`SELECT last_retry_reason_redactable FROM %s WHERE app_name = $1`, table)})
			}
			checkSurfaces(t, appName, surfaces)
		})
	})
}

// readReasons returns the non-empty retry reasons a query yields for appName.
func readReasons(
	ctx context.Context, db sqlutils.DBHandle, query, appName string,
) ([]string, error) {
	rows, err := db.QueryContext(ctx, query, appName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var reasons []string
	for rows.Next() {
		var reason gosql.NullString
		if err := rows.Scan(&reason); err != nil {
			return nil, err
		}
		if reason.Valid && reason.String != "" {
			reasons = append(reasons, reason.String)
		}
	}
	return reasons, rows.Err()
}
