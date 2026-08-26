// Copyright 2025 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package datumrange

import (
	"encoding/binary"
	"math/bits"
	"time"

	"github.com/cockroachdb/cockroach/pkg/sql/rowenc/keyside"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/util/encoding"
	"github.com/cockroachdb/cockroach/pkg/util/timetz"
	"github.com/cockroachdb/errors"
)

// GetRangesBeforeAndAfter returns the size of the before and after ranges based
// on the lower and upper bounds provided. If swap is true, the upper and lower
// bounds of both ranges are swapped. Returns ok=true if these range sizes are
// calculated successfully, and false otherwise. The calculations for
// rangeBefore and rangeAfter are datatype dependent.
//
// For numeric types, we can simply find the difference between the lower and
// upper bounds for rangeBefore/rangeAfter.
//
// For non-numeric types, we can convert each bound into sorted key bytes (CRDB
// key representation) to find their range. As we do need a lot of precision in
// our range estimate, we can remove the common prefix between the lower and
// upper bounds, and limit the byte array to 8 bytes. This also simplifies our
// implementation since we won't need to handle an arbitrary length of bounds.
// Following the conversion, we must zero extend the byte arrays to ensure the
// length is uniform between lower and upper bounds. This process is highlighted
// below, where [\bear - \bobcat] represents the before range and
// [\bluejay - \boar] represents the after range.
//
//	bear    := [18  98  101 97  114 0   1          ]
//	        => [101 97  114 0   1   0   0   0      ]
//
//	bluejay := [18  98  108 117 101 106 97  121 0 1]
//	        => [108 117 101 106 97  121 0   1      ]
//
//	boar    := [18  98  111 97  114 0   1          ]
//	        => [111 97  114 0   1   0   0   0      ]
//
//	bobcat  := [18  98  111 98  99  97  116 0   1  ]
//	        => [111 98  99  97  116 0   1   0      ]
//
// We can now find the range before/after by finding the difference between
// the lower and upper bounds:
//
//		 rangeBefore := [111 98  99  97  116 0   1   0] -
//	                 [101 97  114 0   1   0   0   0]
//
//	  rangeAfter  := [111 97  114 0   1   0   0   0] -
//	                 [108 117 101 106 97  121 0   1]
//
// Subtracting the uint64 representations of the byte arrays, the resulting
// rangeBefore and rangeAfter are:
//
//		 rangeBefore := 8,026,086,756,136,779,776 - 7,305,245,414,897,221,632
//	              := 720,841,341,239,558,100
//
//		 rangeAfter := 8,025,821,355,276,500,992 - 7,815,264,235,947,622,400
//	             := 210,557,119,328,878,600
func GetRangesBeforeAndAfter(
	beforeLowerBound, beforeUpperBound, afterLowerBound, afterUpperBound tree.Datum, swap bool,
) (rangeBefore, rangeAfter float64, ok bool) {
	// If the data types don't match, don't bother trying to calculate the range
	// sizes. This should almost never happen, but we want to avoid type
	// assertion errors below.
	typesMatch :=
		beforeLowerBound.ResolvedType().Equivalent(beforeUpperBound.ResolvedType()) &&
			beforeUpperBound.ResolvedType().Equivalent(afterLowerBound.ResolvedType()) &&
			afterLowerBound.ResolvedType().Equivalent(afterUpperBound.ResolvedType())
	if !typesMatch {
		return 0, 0, false
	}

	if swap {
		beforeLowerBound, beforeUpperBound = beforeUpperBound, beforeLowerBound
		afterLowerBound, afterUpperBound = afterUpperBound, afterLowerBound
	}

	// Byte-encoded types measure width relative to a common prefix removed jointly
	// across both ranges (to keep precision on variable-length values), which a
	// self-contained per-range width can't reproduce, so handle them here rather
	// than via RangeWidth. This includes UUID: RangeWidth measures UUIDs too, but
	// with a different (absolute) metric better suited to cross-range comparison —
	// see RangeWidth.
	switch beforeLowerBound.ResolvedType().Family() {
	case types.StringFamily, types.BytesFamily, types.UuidFamily, types.INetFamily:
		// Convert the datums to encoded keys to approximate the range. We utilize
		// an array to reduce repetitive code.
		boundArr := [4]tree.Datum{
			beforeLowerBound, beforeUpperBound, afterLowerBound, afterUpperBound,
		}
		var boundArrByte [4][]byte

		for i := range boundArr {
			var err error
			// Encode each bound value into a sortable byte format.
			boundArrByte[i], err = keyside.Encode(nil, boundArr[i], encoding.Ascending)
			if err != nil {
				return 0, 0, false
			}
		}

		// Remove common prefix.
		ind := getCommonPrefix(boundArrByte)
		for i := range boundArrByte {
			// Fix length of byte arrays to 8 bytes.
			boundArrByte[i] = getFixedLenArr(boundArrByte[i], ind, 8 /* fixLen */)
		}

		rangeBefore = float64(binary.BigEndian.Uint64(boundArrByte[1]) -
			binary.BigEndian.Uint64(boundArrByte[0]))
		rangeAfter = float64(binary.BigEndian.Uint64(boundArrByte[3]) -
			binary.BigEndian.Uint64(boundArrByte[2]))

		return rangeBefore, rangeAfter, true
	}

	// Numeric and temporal types have a self-contained per-range width, so measure
	// each range independently.
	if rangeBefore, ok := RangeWidth(beforeLowerBound, beforeUpperBound); ok {
		if rangeAfter, ok := RangeWidth(afterLowerBound, afterUpperBound); ok {
			return rangeBefore, rangeAfter, true
		}
	}
	return 0, 0, false
}

// RangeWidth returns the width of the inclusive range [lb, ub] in a
// type-dependent unit: the integer difference for INT, days for DATE,
// nanoseconds for TIMESTAMP, the 128-bit difference for UUID, and so on. lb
// must order at or before ub. Returns ok=false for STRING/BYTES/INET, whose
// width is only meaningful relative to a prefix shared with other ranges (see
// GetRangesBeforeAndAfter), and for unsupported or mismatched bound types.
//
// TODO(drewk): Consider combining this with toQuantileValue.
func RangeWidth(lb, ub tree.Datum) (float64, bool) {
	if !lb.ResolvedType().Equivalent(ub.ResolvedType()) {
		return 0, false
	}
	switch lb.ResolvedType().Family() {
	case types.IntFamily:
		return float64(*ub.(*tree.DInt)) - float64(*lb.(*tree.DInt)), true

	case types.DateFamily:
		lower, upper := lb.(*tree.DDate), ub.(*tree.DDate)
		if !lower.IsFinite() || !upper.IsFinite() {
			return 0, false
		}
		return float64(upper.PGEpochDays()) - float64(lower.PGEpochDays()), true

	case types.DecimalFamily:
		lower, err := lb.(*tree.DDecimal).Float64()
		if err != nil {
			return 0, false
		}
		upper, err := ub.(*tree.DDecimal).Float64()
		if err != nil {
			return 0, false
		}
		return upper - lower, true

	case types.FloatFamily:
		return float64(*ub.(*tree.DFloat)) - float64(*lb.(*tree.DFloat)), true

	case types.UuidFamily:
		// Subtract the raw 16-byte values as a big-endian 128-bit integer (exact,
		// so close bounds do not cancel) and convert to float64 last, keeping the
		// top ~53 bits. The key encoding escapes NUL bytes and is variable-length,
		// so it is not used. lb <= ub keeps the difference non-negative.
		lbU, ubU := lb.(*tree.DUuid).UUID, ub.(*tree.DUuid).UUID
		loDiff, borrow := bits.Sub64(
			binary.BigEndian.Uint64(ubU[8:]), binary.BigEndian.Uint64(lbU[8:]), 0,
		)
		hiDiff, _ := bits.Sub64(
			binary.BigEndian.Uint64(ubU[:8]), binary.BigEndian.Uint64(lbU[:8]), borrow,
		)
		return float64(hiDiff)*0x1p64 + float64(loDiff), true

	case types.TimestampFamily:
		return float64(ub.(*tree.DTimestamp).Time.Sub(lb.(*tree.DTimestamp).Time)), true

	case types.TimestampTZFamily:
		return float64(ub.(*tree.DTimestampTZ).Time.Sub(lb.(*tree.DTimestampTZ).Time)), true

	case types.TimeFamily:
		return float64(*ub.(*tree.DTime)) - float64(*lb.(*tree.DTime)), true

	case types.TimeTZFamily:
		lower, upper := lb.(*tree.DTimeTZ), ub.(*tree.DTimeTZ)
		// timeTZOffsetSecsRange is the total number of possible offset values.
		timeTZOffsetSecsRange := timetz.MaxTimeTZOffsetSecs - timetz.MinTimeTZOffsetSecs + 1
		width := float64(upper.ToTime().Sub(lower.ToTime()) / time.Microsecond)
		width *= float64(timeTZOffsetSecsRange)
		width += float64(upper.OffsetSecs - lower.OffsetSecs)
		return width, true

	default:
		return 0, false
	}
}

// getCommonPrefix returns the first index where the value at said index differs
// across all byte arrays in byteArr. byteArr must contain at least one element
// to compute a common prefix.
func getCommonPrefix(byteArr [4][]byte) int {
	// Checks if the current value at index is the same between all byte arrays.
	currIndMatching := func(ind int) bool {
		for i := 0; i < len(byteArr); i++ {
			if ind >= len(byteArr[i]) || byteArr[0][ind] != byteArr[i][ind] {
				return false
			}
		}
		return true
	}

	ind := 0
	for currIndMatching(ind) {
		ind++
	}

	return ind
}

// getFixedLenArr returns a byte array of size fixLen starting from specified
// index within the original byte array.
func getFixedLenArr(byteArr []byte, ind, fixLen int) []byte {

	if len(byteArr) <= 0 {
		panic(errors.AssertionFailedf("byteArr must have at least one element"))
	}

	if fixLen <= 0 {
		panic(errors.AssertionFailedf("desired fixLen must be greater than 0"))
	}

	if ind < 0 || ind > len(byteArr) {
		panic(errors.AssertionFailedf("ind must be contained within byteArr"))
	}

	// If byteArr is insufficient to hold desired size of byte array (fixLen),
	// allocate new array, else return subarray of size fixLen starting at ind
	if len(byteArr) < ind+fixLen {
		byteArrFix := make([]byte, fixLen)
		copy(byteArrFix, byteArr[ind:])
		return byteArrFix
	}

	return byteArr[ind : ind+fixLen]
}
