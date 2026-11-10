// Copyright 2025 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package insights

import (
	"time"

	"github.com/cockroachdb/cockroach/pkg/sql/pgwire/pgerror"
	"github.com/cockroachdb/cockroach/pkg/sql/sqlcommenter"
	"github.com/cockroachdb/cockroach/pkg/sql/sqlstats"
	"github.com/cockroachdb/cockroach/pkg/sql/sqlstats/insightspb"
	"github.com/cockroachdb/redact"
)

func makeTxnInsight(value *sqlstats.RecordedTxnStats) *insightspb.Transaction {
	var retryReason string
	var retryReasonRedactable redact.RedactableString
	if value.AutoRetryReason != nil {
		retryReasonRedactable = redact.Sprint(value.AutoRetryReason)
		retryReason = retryReasonRedactable.StripMarkers()
	}

	var cpuSQLNanos int64
	if value.ExecStats.SQLCPUTime.Nanoseconds() >= 0 {
		cpuSQLNanos = value.ExecStats.SQLCPUTime.Nanoseconds()
	}

	var errorCode string
	var errorMsg redact.RedactableString
	if value.TxnErr != nil {
		errorCode = pgerror.GetPGCode(value.TxnErr).String()
		errorMsg = redact.Sprint(value.TxnErr)
		if sqlstats.IsSecretError(value.TxnErr) {
			// A transaction failed by a secret-carrying statement carries
			// that statement's error, which can quote the secret, and the
			// insight's error message is collected with its redaction markers
			// intact by unredacted debug zips; keep only its redaction-safe
			// parts.
			errorMsg = errorMsg.Redact()
		}
	}

	status := insightspb.Transaction_Failed
	if value.Committed {
		status = insightspb.Transaction_Completed
	}

	insight := &insightspb.Transaction{
		ID:                        value.TransactionID,
		FingerprintID:             value.FingerprintID,
		UserPriority:              value.Priority.String(),
		ImplicitTxn:               value.ImplicitTxn,
		Contention:                &value.ExecStats.ContentionTime,
		StartTime:                 value.StartTime,
		EndTime:                   value.EndTime,
		User:                      value.UserNormalized,
		ApplicationName:           value.Application,
		RowsRead:                  value.RowsRead,
		RowsWritten:               value.RowsWritten,
		RetryCount:                value.RetryCount,
		AutoRetryReason:           retryReason,
		AutoRetryReasonRedactable: retryReasonRedactable,
		CPUSQLNanos:               cpuSQLNanos,
		LastErrorCode:             errorCode,
		LastErrorMsg:              errorMsg,
		Status:                    status,
	}

	return insight
}

func makeStmtInsight(value *sqlstats.RecordedStmtStats) *insightspb.Statement {
	var autoRetryReason string
	var autoRetryReasonRedactable redact.RedactableString
	if value.AutoRetryReason != nil {
		autoRetryReasonRedactable = redact.Sprint(value.AutoRetryReason)
		autoRetryReason = autoRetryReasonRedactable.StripMarkers()
	}

	var contention *time.Duration
	var cpuSQLNanos int64
	if value.ExecStats != nil {
		contention = &value.ExecStats.ContentionTime
		cpuSQLNanos = value.ExecStats.SQLCPUTime.Nanoseconds()
	}

	var errorCode string
	var errorMsg redact.RedactableString
	if value.StatementError != nil {
		errorCode = pgerror.GetPGCode(value.StatementError).String()
		errorMsg = redact.Sprint(value.StatementError)
		if sqlstats.IsSecretError(value.StatementError) {
			// The error of a failed secret-carrying statement can quote the
			// secret, and the insight's error message is collected with its
			// redaction markers intact by unredacted debug zips; keep only
			// its redaction-safe parts.
			errorMsg = errorMsg.Redact()
		}
	}

	insight := &insightspb.Statement{
		ID:                        value.StatementID,
		FingerprintID:             value.FingerprintID,
		LatencyInSeconds:          value.ServiceLatencySec,
		Query:                     value.Query,
		Status:                    getInsightStatus(value.StatementError),
		StartTime:                 value.StartTime,
		EndTime:                   value.EndTime,
		FullScan:                  value.FullScan,
		PlanGist:                  value.PlanGist,
		Retries:                   int64(value.AutoRetryCount),
		AutoRetryReason:           autoRetryReason,
		AutoRetryReasonRedactable: autoRetryReasonRedactable,
		RowsRead:                  value.RowsRead,
		RowsWritten:               value.RowsWritten,
		Nodes:                     value.Nodes,
		KVNodeIDs:                 value.KVNodeIDs,
		Contention:                contention,
		IndexRecommendations:      value.IndexRecommendations,
		Database:                  value.Database,
		CPUSQLNanos:               cpuSQLNanos,
		ErrorCode:                 errorCode,
		ErrorMsg:                  errorMsg,
		QueryTags:                 toSqlCommentTags(value.QueryTags),
	}

	return insight
}

func getInsightStatus(statementError error) insightspb.Statement_Status {
	if statementError == nil {
		return insightspb.Statement_Completed
	}

	return insightspb.Statement_Failed
}

func toSqlCommentTags(sqlCommentsTags []sqlcommenter.QueryTag) []*insightspb.QueryTag {
	commenterTags := make([]*insightspb.QueryTag, 0, len(sqlCommentsTags))
	for _, tag := range sqlCommentsTags {
		commenterTags = append(commenterTags, &insightspb.QueryTag{
			Name:  tag.Key,
			Value: string(tag.Value),
		})
	}
	return commenterTags
}
