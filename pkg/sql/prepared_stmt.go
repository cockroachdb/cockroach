// Copyright 2016 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sql

import (
	"context"
	"unsafe"

	"github.com/cockroachdb/cockroach/pkg/server/telemetry"
	"github.com/cockroachdb/cockroach/pkg/settings"
	"github.com/cockroachdb/cockroach/pkg/sql/appstatspb"
	"github.com/cockroachdb/cockroach/pkg/sql/clusterunique"
	"github.com/cockroachdb/cockroach/pkg/sql/flowinfra"
	"github.com/cockroachdb/cockroach/pkg/sql/pgwire/pgwirebase"
	"github.com/cockroachdb/cockroach/pkg/sql/prep"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/sqltelemetry"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/util/fsm"
	"github.com/cockroachdb/cockroach/pkg/util/mon"
)

// preparedStatementsAccessor gives a planner access to a session's collection
// of prepared statements.
type preparedStatementsAccessor interface {
	// List returns all prepared statements as a map keyed by name.
	// The map itself is a copy of the prepared statements.
	List() map[string]*prep.Statement
	// Get returns the prepared statement with the given name. The returned bool
	// is false if a statement with the given name doesn't exist.
	Get(name string) (*prep.Statement, bool)
	// Delete removes the PreparedStatement with the provided name from the
	// collection. If a portal exists for that statement, it is also removed.
	// The method returns true if statement with that name was found and removed,
	// false otherwise.
	Delete(ctx context.Context, name string) bool
	// DeleteAll removes all prepared statements and portals from the collection.
	DeleteAll(ctx context.Context)
}

// emptyPreparedStatements is the default impl used by the planner when the
// connExecutor is not available.
type emptyPreparedStatements struct{}

var _ preparedStatementsAccessor = emptyPreparedStatements{}

func (e emptyPreparedStatements) List() map[string]*prep.Statement {
	return nil
}

func (e emptyPreparedStatements) Get(string) (*prep.Statement, bool) {
	return nil, false
}

func (e emptyPreparedStatements) Delete(context.Context, string) bool {
	return false
}

func (e emptyPreparedStatements) DeleteAll(context.Context) {
}

// multipleActivePortalsClusterSettingName is the name of the cluster setting
// that controls whether the multiple_active_portals_enabled session variable
// has any effect.
const multipleActivePortalsClusterSettingName = "sql.pgwire.multiple_active_portals.enabled"

// multipleActivePortalsEnabled is a cluster-wide kill switch for the multiple
// active portals (pausable portals) preview feature. When it is false, portals
// are never made pausable, regardless of the multiple_active_portals_enabled
// session variable. This allows operators to prevent users from opting into the
// preview feature, which non-admin users otherwise can do for their own
// sessions.
var multipleActivePortalsEnabled = settings.RegisterBoolSetting(
	settings.ApplicationLevel,
	multipleActivePortalsClusterSettingName,
	"if false, the multiple active portals preview feature is disabled and the "+
		"multiple_active_portals_enabled session variable has no effect",
	true,
	settings.WithPublic,
)

// PortalPausablity mark if the portal is pausable and the reason. This is
// needed to give the correct error for usage of multiple active portals.
type PortalPausablity int64

const (
	// PortalPausabilityDisabled is the default status of a portal when
	// the session variable multiple_active_portals_enabled or the cluster
	// setting sql.pgwire.multiple_active_portals.enabled is false.
	PortalPausabilityDisabled PortalPausablity = iota
	// PausablePortal is set when the session variable multiple_active_portals_enabled
	// is set to true and the underlying statement is a read-only SELECT query
	// with no sub-queries or post-queries.
	PausablePortal
	// NotPausablePortalForUnsupportedStmt is used when the cluster setting
	// the session variable multiple_active_portals_enabled is set to true, while
	// we don't support underlying statement.
	NotPausablePortalForUnsupportedStmt
)

// PreparedPortal is a PreparedStatement that has been bound with query
// arguments.
type PreparedPortal struct {
	// Fields below are initialized when creating the PreparedPortal and aren't
	// modified later.
	Name  string
	Stmt  *prep.Statement
	Qargs tree.QueryArguments

	// OutFormats contains the requested formats for the output columns.
	OutFormats []pgwirebase.FormatCode

	// Fields below might be updated throughout the PreparedPortal's lifecycle.

	// exhausted tracks whether this portal has already been fully exhausted,
	// meaning that any additional attempts to execute it should return no
	// rows.
	exhausted bool

	// portalPausablity is used to log the correct error message when user pause
	// a portal.
	// See comments for PortalPausablity for more details.
	portalPausablity PortalPausablity

	// pauseInfo is the saved info needed for a pausable portal.
	pauseInfo *portalPauseInfo
}

// makePreparedPortal creates a new PreparedPortal.
//
// accountForCopy() doesn't need to be called on the prepared statement.
func (ex *connExecutor) makePreparedPortal(
	ctx context.Context,
	name string,
	stmt *prep.Statement,
	qargs tree.QueryArguments,
	outFormats []pgwirebase.FormatCode,
) (PreparedPortal, error) {
	portal := PreparedPortal{
		Name:       name,
		Stmt:       stmt,
		Qargs:      qargs,
		OutFormats: outFormats,
	}

	if ex.sessionData().MultipleActivePortalsEnabled &&
		multipleActivePortalsEnabled.Get(&ex.server.cfg.Settings.SV) {
		// Do not even try running EXPLAIN ANALYZE statements via the pausable
		// portal path since it doesn't make much sense to do so - the result
		// rows can only be produced _after_ the query execution completes, so
		// there are no actual pauses during the execution (plus the
		// implementation of EXPLAIN ANALYZE in the connExecutor is quite
		// special, and it seems hard to make it work with pausable portals
		// model).
		_, isExplainAnalyze := stmt.AST.(*tree.ExplainAnalyze)
		if ex.executorType != executorTypeInternal && !isExplainAnalyze {
			telemetry.Inc(sqltelemetry.StmtsTriedWithPausablePortals)
			// We will check whether the statement itself is pausable (i.e., that it
			// doesn't contain DDL or mutations) when we build the plan.
			portal.pauseInfo = &portalPauseInfo{}
			portal.pauseInfo.dispatchToExecutionEngine.queryStats = &topLevelQueryStats{}
			portal.portalPausablity = PausablePortal
		}
	}
	return portal, portal.accountForCopy(ctx, &ex.extraTxnState.prepStmtsNamespaceMemAcc, name)
}

func (ex *connExecutor) disablePortalPausability(portal *PreparedPortal) {
	portal.portalPausablity = PortalPausabilityDisabled
	portal.pauseInfo = nil
	// Since the PreparedPortal is stored by value in the map, we need to
	// explicitly update it. (Note that PreparedPortal.pauseInfo is stored by
	// pointer, so modifications to portalPauseInfo will be reflected in the map
	// automatically.)
	ex.extraTxnState.prepStmtsNamespace.portals[portal.Name] = *portal
}

// accountForCopy updates the state to account for the copy of the
// PreparedPortal (p is the copy).
func (p *PreparedPortal) accountForCopy(
	ctx context.Context, prepStmtsNamespaceMemAcc *mon.BoundAccount, portalName string,
) error {
	if err := prepStmtsNamespaceMemAcc.Grow(ctx, p.size(portalName)); err != nil {
		return err
	}
	// Only increment the reference if we're going to keep it.
	p.Stmt.IncRef(ctx)
	return nil
}

// close closes this portal.
func (p *PreparedPortal) close(
	ctx context.Context, prepStmtsNamespaceMemAcc *mon.BoundAccount, portalName string,
) {
	prepStmtsNamespaceMemAcc.Shrink(ctx, p.size(portalName))
	p.Stmt.DecRef(ctx)
	if p.pauseInfo != nil {
		p.pauseInfo.cleanupAll(ctx)
		p.pauseInfo = nil
	}
}

func (p *PreparedPortal) size(portalName string) int64 {
	return int64(uintptr(len(portalName)) + unsafe.Sizeof(p))
}

// isPausable checks if a portal is pausable.
func (p *PreparedPortal) isPausable() bool {
	return p != nil && p.pauseInfo != nil
}

// cleanupFuncQueue stores cleanup functions for a portal. The clean-up
// functions are added during the first-time execution of a portal. When the
// first-time execution is finished, we mark isComplete to true.
//
// Generally, cleanup functions should be added in a defer (assuming that
// originally they were deferred as well). The functions will be appended to the
// end of the queue, which preserves the order of their execution if pausable
// portals model wasn't used.
type cleanupFuncQueue struct {
	queue      []func(context.Context)
	isComplete bool
}

func (n *cleanupFuncQueue) appendFunc(f func(context.Context)) {
	n.queue = append(n.queue, f)
}

func (n *cleanupFuncQueue) run(ctx context.Context) {
	for i := 0; i < len(n.queue); i++ {
		n.queue[i](ctx)
	}
	*n = cleanupFuncQueue{}
}

// instrumentationHelperWrapper wraps the instrumentation helper.
// We need to maintain it for a paused portal.
type instrumentationHelperWrapper struct {
	ctx context.Context
	ih  instrumentationHelper
}

// portalPauseInfo stores info that enables the pause of a portal. After pausing
// the portal, execute any other statement, and come back to re-execute it or
// close it.
type portalPauseInfo struct {
	// curRes is the result channel of the current (or last, if the portal is
	// closing) portal execution. It is assumed to be a pgwire.limitedCommandResult.
	curRes RestrictedCommandResult
	// The following 4 structs store information to persist for a portal's
	// execution, as well as cleanup functions to be called when the portal is
	// closed. These structs correspond to a function call chain for a query's
	// execution:
	//   - connExecutor.execPortal()
	//   - connExecutor.execStmtInOpenStateCleanup()
	//   - connExecutor.dispatchToExecutionEngine()
	//   - DistSQLPlanner.Run()
	//
	// Each struct has two main parts:
	// 1. Fields that need to be retained for a resumption of a portal's execution.
	// 2. A cleanup function stack that will be called when the portal's execution
	//    has to be terminated or when the portal is to be closed. Each stack is
	//    defined as a closure in its corresponding function.
	//
	// When closing a portal, we need to follow the reverse order of its execution,
	// which means running the cleanup functions of the four structs in the
	// following order:
	//   - resumableFlow.cleanup
	//   - dispatchToExecutionEngine.cleanup
	//   - execStmtInOpenState.cleanup
	//   - exhaustPortal.cleanup
	//
	// If an error occurs in any of these functions, we run the cleanup functions of
	// this layer and its children layers, and propagate the error to the parent
	// layer. For example, if an error occurs in execStmtInOpenStateCleanup(), we
	// run the cleanup functions in the following order:
	//   - resumableFlow.cleanup
	//   - dispatchToExecutionEngine.cleanup
	//   - execStmtInOpenState.cleanup
	//
	// When exiting connExecutor.execStmtInOpenState(), we finally run the
	// exhaustPortal.cleanup function in connExecutor.execPortal().
	exhaustPortal struct {
		cleanup cleanupFuncQueue
	}

	// TODO(sql-session): replace certain fields here with planner.
	// https://github.com/cockroachdb/cockroach/issues/99625
	execStmtInOpenState struct {
		spCtx context.Context
		// queryID stores the id of the query that this portal bound to. When we re-execute
		// an existing portal, we should use the same query id.
		queryID clusterunique.ID
		// ihWrapper stores the instrumentation helper that should be reused for
		// each execution of the portal.
		ihWrapper *instrumentationHelperWrapper
		// cancelQueryFunc will be called to cancel the context of the query when
		// the portal is closed.
		cancelQueryFunc context.CancelFunc
		// cancelQueryCtx is the context to be canceled when closing the portal.
		cancelQueryCtx context.Context
		// retPayload is needed for the cleanup steps as we will have to check the
		// latest encountered error, so this field should be updated for each execution.
		retPayload fsm.EventPayload
		// retErr is needed for the cleanup steps as we will have to check the latest
		// encountered error, so this field should be updated for each execution.
		retErr  error
		cleanup cleanupFuncQueue
	}

	dispatchReadCommittedStmtToExecutionEngine struct {
		// autoRetryStmtReason is the planner.autoRetryStmtReason to restore when
		// resuming a portal.
		autoRetryStmtReason error
		// autoRetryStmtCounter is the planner.autoRetryStmtCounter to restore when
		// resuming a portal.
		autoRetryStmtCounter int
	}

	// TODO(sql-session): replace certain fields here with planner.
	// https://github.com/cockroachdb/cockroach/issues/99625
	dispatchToExecutionEngine struct {
		// rowsAffected is the number of rows queried with this portal. It is
		// accumulated from each portal execution, and will be logged when this portal
		// is closed.
		rowsAffected int
		// stmtFingerprintID is the fingerprint id of the underlying statement.
		stmtFingerprintID appstatspb.StmtFingerprintID
		// planTop collects the properties of the current plan being prepared.
		// We reuse it when re-executing the portal.
		// TODO(yuzefovich): consider refactoring distSQLFlowInfos from planTop to
		// avoid storing the planTop here.
		planTop planTop
		// queryStats stores statistics on query execution. It is incremented for
		// each execution of the portal.
		queryStats *topLevelQueryStats
		cleanup    cleanupFuncQueue
	}

	resumableFlow struct {
		// We need to store the flow for a portal so that when re-executing it, we
		// continue from the previous execution. It lives along with the portal, and
		// will be cleaned-up when the portal is closed.
		flow flowinfra.Flow
		// outputTypes are the types of the result columns produced by the physical plan.
		// We need this as when re-executing the portal, we are reusing the flow
		// with the new receiver, but not re-generating the physical plan.
		outputTypes []*types.T
		// forwardRoutineMetadata saves the decision DistSQLPlanner.Run made on
		// the first execution: whether routines may report their statistics
		// straight into the DistSQLReceiver, which is safe only when nothing
		// else pushes into it concurrently. Resuming the portal reuses the flow
		// with a new receiver on a reset planner, so it installs the forwarder
		// again when this is true.
		forwardRoutineMetadata bool
		cleanup                cleanupFuncQueue
	}
}

// cleanupAll is to run all the cleanup layers.
func (pm *portalPauseInfo) cleanupAll(ctx context.Context) {
	pm.resumableFlow.cleanup.run(ctx)
	pm.dispatchToExecutionEngine.cleanup.run(ctx)
	pm.execStmtInOpenState.cleanup.run(ctx)
	pm.exhaustPortal.cleanup.run(ctx)
}

// isQueryIDSet returns true if the query id for the portal is set.
func (pm *portalPauseInfo) isQueryIDSet() bool {
	return !pm.execStmtInOpenState.queryID.Equal(clusterunique.ID{}.Uint128)
}
