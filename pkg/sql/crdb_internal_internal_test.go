// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package sql

import (
	"testing"

	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/redact"
	"github.com/stretchr/testify/require"
)

func TestRetryReasonDatums(t *testing.T) {
	defer leaktest.AfterTest(t)()
	redactable := redact.Sprintf("conflict on key %s", "secret")
	const markerFree = "conflict on key secret"
	for _, tc := range []struct {
		name          string
		redactable    redact.RedactableString
		markerFree    string
		shouldRedact  bool
		expReason     string
		expRedactable string
	}{
		{name: "no retry", expReason: "NULL", expRedactable: "NULL"},
		{name: "no retry, redacted", shouldRedact: true, expReason: "NULL", expRedactable: "NULL"},
		{name: "unredacted", redactable: redactable, markerFree: markerFree,
			expReason: "conflict on key secret", expRedactable: "conflict on key ‹secret›"},
		{name: "redacted", redactable: redactable, markerFree: markerFree, shouldRedact: true,
			expReason: "conflict on key ‹×›", expRedactable: "conflict on key ‹×›"},
		{name: "pre-27.1 node, unredacted", markerFree: markerFree,
			expReason: "conflict on key secret", expRedactable: "NULL"},
		{name: "pre-27.1 node, redacted", markerFree: markerFree, shouldRedact: true,
			expReason: "NULL", expRedactable: "NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			str := func(d tree.Datum) string {
				if d == tree.DNull {
					return "NULL"
				}
				return string(tree.MustBeDString(d))
			}
			reason, reasonRedactable := retryReasonDatums(tc.redactable, tc.markerFree, tc.shouldRedact)
			require.Equal(t, tc.expReason, str(reason))
			require.Equal(t, tc.expRedactable, str(reasonRedactable))
		})
	}
}
