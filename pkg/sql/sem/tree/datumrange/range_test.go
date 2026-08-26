// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package datumrange

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/util/timeofday"
	"github.com/cockroachdb/cockroach/pkg/util/timetz"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil/pgdate"
	"github.com/cockroachdb/cockroach/pkg/util/uuid"
	"github.com/stretchr/testify/require"
)

func TestRangeWidth(t *testing.T) {
	// uuidHiLo builds a UUID from its high and low 8 bytes (big-endian).
	uuidHiLo := func(hi, lo uint64) *tree.DUuid {
		var b [16]byte
		binary.BigEndian.PutUint64(b[:8], hi)
		binary.BigEndian.PutUint64(b[8:], lo)
		u, err := uuid.FromBytes(b[:])
		require.NoError(t, err)
		return tree.NewDUuid(tree.DUuid{UUID: u})
	}
	dec := func(s string) *tree.DDecimal {
		d, err := tree.ParseDDecimal(s)
		require.NoError(t, err)
		return d
	}
	date := func(pgEpochDays int32) *tree.DDate {
		return tree.NewDDate(pgdate.MakeDateFromPGEpochClampFinite(pgEpochDays))
	}
	ts := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	const oneSecondNanos = float64(time.Second)

	testCases := []struct {
		name          string
		lb, ub        tree.Datum
		expectedWidth float64
		expectedOK    bool
	}{
		{name: "int", lb: tree.NewDInt(3), ub: tree.NewDInt(10), expectedWidth: 7, expectedOK: true},
		{name: "float", lb: tree.NewDFloat(1.5), ub: tree.NewDFloat(4.0), expectedWidth: 2.5, expectedOK: true},
		{name: "date", lb: date(10), ub: date(17), expectedWidth: 7, expectedOK: true},
		{name: "decimal", lb: dec("1.5"), ub: dec("4.0"), expectedWidth: 2.5, expectedOK: true},
		{
			name: "timestamp", lb: tree.MustMakeDTimestamp(ts, time.Microsecond),
			ub:            tree.MustMakeDTimestamp(ts.Add(time.Second), time.Microsecond),
			expectedWidth: oneSecondNanos, expectedOK: true,
		},
		{
			name: "timestamptz", lb: tree.MustMakeDTimestampTZ(ts, time.Microsecond),
			ub:            tree.MustMakeDTimestampTZ(ts.Add(time.Second), time.Microsecond),
			expectedWidth: oneSecondNanos, expectedOK: true,
		},
		{
			// DTime is microseconds since midnight, so one second of width is 1e6.
			name: "time", lb: tree.MakeDTime(timeofday.New(0, 0, 0, 0)),
			ub: tree.MakeDTime(timeofday.New(0, 0, 1, 0)), expectedWidth: 1e6, expectedOK: true,
		},
		{
			// With equal offsets a one-microsecond time-of-day difference scales by
			// the full offset range (see RangeWidth's timetz case).
			name: "timetz", lb: tree.NewDTimeTZFromOffset(timeofday.New(0, 0, 0, 0), 0),
			ub:            tree.NewDTimeTZFromOffset(timeofday.New(0, 0, 0, 1), 0),
			expectedWidth: float64(timetz.MaxTimeTZOffsetSecs - timetz.MinTimeTZOffsetSecs + 1), expectedOK: true,
		},
		{name: "non-finite date", lb: date(10), ub: tree.NewDDate(pgdate.PosInfDate), expectedOK: false},
		{name: "decimal out of float64 range", lb: dec("1"), ub: dec("1e1000"), expectedOK: false},
		{
			// High-byte difference dominates: 5 << 64.
			name: "uuid high bytes", lb: uuidHiLo(10, 0), ub: uuidHiLo(15, 0),
			expectedWidth: 5 * 0x1p64, expectedOK: true,
		},
		{
			// The 128-bit subtraction captures a pure low-byte difference exactly,
			// rather than rounding it away.
			name: "uuid low bytes", lb: uuidHiLo(7, 1), ub: uuidHiLo(7, 9),
			expectedWidth: 8, expectedOK: true,
		},
		{
			// (3<<64) - (2<<64 + 2^63) = 2^63: the low-byte borrow propagates.
			name: "uuid low-byte borrow", lb: uuidHiLo(2, 1<<63), ub: uuidHiLo(3, 0),
			expectedWidth: 0x1p63, expectedOK: true,
		},
		{name: "string unsupported", lb: tree.NewDString("a"), ub: tree.NewDString("z"), expectedOK: false},
		{name: "mismatched types", lb: tree.NewDInt(1), ub: tree.NewDFloat(2), expectedOK: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			width, ok := RangeWidth(tc.lb, tc.ub)
			require.Equal(t, tc.expectedOK, ok)
			if ok {
				require.Equal(t, tc.expectedWidth, width)
			}
		})
	}
}
