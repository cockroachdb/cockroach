// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package insights

import (
	"testing"

	"github.com/cockroachdb/cockroach/pkg/sql/sqlstats"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/redact"
	"github.com/stretchr/testify/require"
)

// divergentError's Error method and redactable form disagree, which nothing
// stops an error type from doing.
type divergentError struct{}

func (divergentError) Error() string { return "error text" }

func (divergentError) SafeFormat(p redact.SafePrinter, _ rune) {
	p.Printf("safe text %s", "unsafe text")
}

// TestRetryReasonFormsAgree checks that an insight's marker-free retry reason
// is its redactable retry reason without markers, as insightspb documents,
// even for an error whose Error method says something else.
func TestRetryReasonFormsAgree(t *testing.T) {
	defer leaktest.AfterTest(t)()

	var err error = divergentError{}
	const expected = "safe text unsafe text"

	txn := makeTxnInsight(&sqlstats.RecordedTxnStats{AutoRetryReason: err})
	require.Equal(t, redact.RedactableString("safe text ‹unsafe text›"), txn.AutoRetryReasonRedactable)
	require.Equal(t, expected, txn.AutoRetryReason)

	stmt := makeStmtInsight(&sqlstats.RecordedStmtStats{AutoRetryReason: err})
	require.Equal(t, redact.RedactableString("safe text ‹unsafe text›"), stmt.AutoRetryReasonRedactable)
	require.Equal(t, expected, stmt.AutoRetryReason)
}
