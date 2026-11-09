// Copyright 2014 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package server

import (
	"context"

	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/server/authserver"
	"github.com/cockroachdb/cockroach/pkg/server/serverpb"
	"github.com/cockroachdb/cockroach/pkg/server/srverrors"
	"github.com/cockroachdb/cockroach/pkg/sql/appstatspb"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/catconstants"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *statusServer) Statements(
	ctx context.Context, req *serverpb.StatementsRequest,
) (*serverpb.StatementsResponse, error) {
	if req.Combined {
		combinedRequest := serverpb.CombinedStatementsStatsRequest{
			Start: req.Start,
			End:   req.End,
		}
		return s.CombinedStatementStats(ctx, &combinedRequest)
	}

	ctx = authserver.ForwardSQLIdentityThroughRPCCalls(ctx)
	ctx = s.AnnotateCtx(ctx)

	if err := s.privilegeChecker.RequireViewActivityOrViewActivityRedactedPermission(ctx); err != nil {
		return nil, err
	}
	shouldRedact, err := s.privilegeChecker.ShouldRedactActivity(ctx)
	if err != nil {
		return nil, srverrors.ServerError(ctx, err)
	}

	if s.serverIterator.getID() == 0 {
		return nil, status.Errorf(codes.Unavailable, "nodeID not set")
	}

	response := &serverpb.StatementsResponse{
		Statements:            []serverpb.StatementsResponse_CollectedStatementStatistics{},
		LastReset:             timeutil.Now(),
		InternalAppNamePrefix: catconstants.InternalAppNamePrefix,
	}

	localReq := &serverpb.StatementsRequest{
		NodeID:    "local",
		FetchMode: req.FetchMode,
	}

	if len(req.NodeID) > 0 {
		requestedNodeID, local, err := s.parseNodeID(req.NodeID)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if local {
			resp, err := statementsLocal(
				ctx,
				roachpb.NodeID(s.serverIterator.getID()),
				s.sqlServer,
				req.FetchMode)
			if err != nil {
				return nil, err
			}
			if shouldRedact && (s.knobs == nil || !s.knobs.DisableLocalActivityRedaction) {
				redactStatementErrors(resp.Statements)
			}
			return resp, nil
		}
		status, err := s.dialNode(ctx, requestedNodeID)
		if err != nil {
			return nil, err
		}
		resp, err := status.Statements(ctx, localReq)
		if err != nil {
			return nil, err
		}
		// The remote node redacts its response itself, unless it runs an older
		// binary in a mixed-version cluster, so redact here as well.
		if shouldRedact {
			redactStatementErrors(resp.Statements)
		}
		return resp, nil
	}

	nodeStatement := func(ctx context.Context, status serverpb.RPCStatusClient, _ roachpb.NodeID) (interface{}, error) {
		return status.Statements(ctx, localReq)
	}

	if err := iterateNodes(ctx, s.serverIterator, s.stopper, "statement statistics",
		noTimeout,
		s.dialNode,
		nodeStatement,
		func(nodeID roachpb.NodeID, resp interface{}) {
			statementsResp := resp.(*serverpb.StatementsResponse)
			response.Statements = append(response.Statements, statementsResp.Statements...)
			response.Transactions = append(response.Transactions, statementsResp.Transactions...)
			if response.LastReset.After(statementsResp.LastReset) {
				response.LastReset = statementsResp.LastReset
			}
		},
		func(nodeID roachpb.NodeID, err error) {
			// TODO(couchand): do something here...
		},
	); err != nil {
		return nil, err
	}
	// See the comment on the single-node case above.
	if shouldRedact {
		redactStatementErrors(response.Statements)
	}

	return response, nil
}

// redactStatementErrors replaces the error text of failed statements, which
// can quote values read from user tables, in place. Unlike
// SensitiveInfo.GetScrubbedCopy, it keeps the plan, as
// crdb_internal.node_statement_statistics does.
func redactStatementErrors(stmts []serverpb.StatementsResponse_CollectedStatementStatistics) {
	for i := range stmts {
		if stmts[i].Stats.SensitiveInfo.LastErr != "" {
			stmts[i].Stats.SensitiveInfo.LastErr = "<redacted>"
		}
	}
}

func statementsLocal(
	ctx context.Context,
	nodeID roachpb.NodeID,
	sqlServer *SQLServer,
	fetchMode serverpb.StatementsRequest_FetchMode,
) (*serverpb.StatementsResponse, error) {
	var stmtStats []appstatspb.CollectedStatementStatistics
	var txnStats []appstatspb.CollectedTransactionStatistics
	var err error

	if fetchMode != serverpb.StatementsRequest_TxnStatsOnly {
		stmtStats, err = sqlServer.pgServer.SQLServer.GetUnscrubbedStmtStats(ctx)
		if err != nil {
			return nil, err
		}
	}

	if fetchMode != serverpb.StatementsRequest_StmtStatsOnly {
		txnStats, err = sqlServer.pgServer.SQLServer.GetUnscrubbedTxnStats(ctx)
		if err != nil {
			return nil, err
		}
	}

	lastReset := sqlServer.pgServer.SQLServer.GetStmtStatsLastReset()

	resp := &serverpb.StatementsResponse{
		Statements:            make([]serverpb.StatementsResponse_CollectedStatementStatistics, len(stmtStats)),
		LastReset:             lastReset,
		InternalAppNamePrefix: catconstants.InternalAppNamePrefix,
		Transactions:          make([]serverpb.StatementsResponse_ExtendedCollectedTransactionStatistics, len(txnStats)),
	}

	for i, txn := range txnStats {
		resp.Transactions[i] = serverpb.StatementsResponse_ExtendedCollectedTransactionStatistics{
			StatsData: txn,
			NodeID:    nodeID,
		}
	}

	for i, stmt := range stmtStats {
		resp.Statements[i] = serverpb.StatementsResponse_CollectedStatementStatistics{
			Key: serverpb.StatementsResponse_ExtendedStatementStatisticsKey{
				KeyData: stmt.Key,
				NodeID:  nodeID,
			},
			ID:    stmt.ID,
			Stats: stmt.Stats,
		}
	}

	return resp, nil
}
