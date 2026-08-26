// Copyright 2019 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package props

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/sql/opt"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/cat"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/constraint"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/errors"
)

func TestEqEstimate(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	emptyHist := &Histogram{}
	emptyHist.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, []cat.HistogramBucket{}, 0 /* resolution */)

	if eq := emptyHist.EqEstimate(ctx, tree.NewDInt(0)); eq != 0 {
		t.Errorf("expected %f but found %f", 0.0, eq)
	}

	//   0  1  3  3   4  5   0  0   40  35
	// <--- 1 --- 10 --- 25 --- 30 ---- 42
	histData := []cat.HistogramBucket{
		{NumRange: 0, DistinctRange: 0, NumEq: 1, UpperBound: tree.NewDInt(1)},
		{NumRange: 3, DistinctRange: 2, NumEq: 3, UpperBound: tree.NewDInt(10)},
		{NumRange: 4, DistinctRange: 2, NumEq: 5, UpperBound: tree.NewDInt(25)},
		{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(30)},
		{NumRange: 40, DistinctRange: 7, NumEq: 35, UpperBound: tree.NewDInt(42)},
	}
	h := &Histogram{}
	h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, histData, 0 /* resolution */)

	testData := []struct {
		datum    tree.Datum
		expected float64
	}{
		{tree.NewDInt(1), 1},
		{tree.NewDInt(9), 3.0 / 2},
		{tree.NewDInt(10), 3},
		{tree.NewDInt(11), 4.0 / 2},
		{tree.NewDInt(25), 5},
		{tree.NewDInt(28), 0},
		{tree.NewDInt(30), 0},
		{tree.NewDInt(35), 40.0 / 7},
		{tree.NewDInt(42), 35},
		// Use an all-bucket average for values outside the bounds of the
		// histogram.
		{tree.NewDInt(0), h.ValuesCount() / h.DistinctValuesCount()},
		{tree.NewDInt(43), h.ValuesCount() / h.DistinctValuesCount()},
	}

	for i, tc := range testData {
		if eq := h.EqEstimate(ctx, tc.datum); eq != tc.expected {
			t.Errorf("testcase %d: expected %f but found %f", i, tc.expected, eq)
		}
	}
}

// densityTestBuckets returns buckets populated over [10, 20] with 9 + 2 = 11
// distinct values, for a density of 1.1 distinct values per unit of width,
// bracketed by the empty outer buckets that stats collection adds.
func densityTestBuckets() []cat.HistogramBucket {
	return []cat.HistogramBucket{
		{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(math.MinInt64)},
		{NumRange: 0, DistinctRange: 0, NumEq: 100, UpperBound: tree.NewDInt(10)},
		{NumRange: 900, DistinctRange: 9, NumEq: 100, UpperBound: tree.NewDInt(20)},
		{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(math.MaxInt64)},
	}
}

// densityTestDensity is the density of densityTestBuckets. It is typed so that
// expected values round per operation like the runtime arithmetic.
const densityTestDensity = float64(1.1)

func TestDistinctCountFromDensity(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	evalCtx.SessionData().OptimizerClampHistogramSelectivityByDensity = true
	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanConstColumns = true

	intHist, strHist := &Histogram{}, &Histogram{}
	intHist.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, densityTestBuckets(), 0 /* resolution */)
	strHist.Init(ctx, &evalCtx, opt.ColumnID(1), types.String, []cat.HistogramBucket{
		{NumRange: 0, DistinctRange: 0, NumEq: 100, UpperBound: tree.NewDString("a")},
		{NumRange: 900, DistinctRange: 9, NumEq: 100, UpperBound: tree.NewDString("m")},
	}, 0 /* resolution */)

	// An expected value of zero means no estimate; otherwise it is at least one.
	testCases := []struct {
		name       string
		h          *Histogram
		constraint string
		expected   float64
	}{
		{name: "range inside populated range", h: intHist, constraint: "/1: [/12 - /15]", expected: 3 * densityTestDensity},
		{name: "range outside populated range", h: intHist, constraint: "/1: [/100 - /103]", expected: 3 * densityTestDensity},
		{name: "disjoint ranges sum their widths", h: intHist, constraint: "/1: [/12 - /15] [/100 - /103]", expected: 6 * densityTestDensity},
		{name: "point", h: intHist, constraint: "/1: [/12 - /12]", expected: 1},
		{name: "points and range", h: intHist, constraint: "/1: [/12 - /14] [/50 - /50]", expected: 1 + 2*densityTestDensity},
		{name: "is null", h: intHist, constraint: "/1: [/NULL - /NULL]", expected: 1},
		{name: "unbounded range", h: intHist, constraint: "/1: [/30 - ]"},
		{name: "estimate is bounded by the input's distinct count", h: intHist, constraint: "/1: [/0 - /100000]", expected: intHist.DistinctValuesCount()},
		// A descending span stores the larger value first.
		{name: "descending range", h: intHist, constraint: "/-1: [/15 - /12]", expected: 3 * densityTestDensity},
		{name: "string point", h: strHist, constraint: "/1: [/b - /b]", expected: 1},
		{name: "string range", h: strHist, constraint: "/1: [/b - /f]"},
		// Filter rewrites a constant column beyond the exact prefix to a single
		// point span.
		{name: "constant column beyond exact prefix", h: intHist, constraint: "/2/1: [/1/12 - /1/12] [/3/12 - /3/12]", expected: 1},
		// Within the exact prefix each span counts, overshooting for a constant.
		{name: "constant column within exact prefix", h: intHist, constraint: "/1/2: [/1/12 - /1/12] [/1/14 - /1/14]", expected: 2},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := constraint.ParseConstraint(&evalCtx, tc.constraint)
			if distinct := tc.h.Filter(ctx, &c).DensityDistinctCount(); distinct != tc.expected {
				t.Errorf("expected distinct=%v, got %v", tc.expected, distinct)
			}
		})
	}

	// The upper outer bucket can carry range mass after addOuterBuckets. It must
	// still be excluded, or its width stretches to the type's max and collapses
	// the density.
	t.Run("outer bucket with range mass is excluded", func(t *testing.T) {
		buckets := densityTestBuckets()
		buckets[3].NumRange, buckets[3].DistinctRange = 50, 5
		h := &Histogram{}
		h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, buckets, 0 /* resolution */)
		c := constraint.ParseConstraint(&evalCtx, "/1: [/12 - /15]")
		if distinct := h.Filter(ctx, &c).DensityDistinctCount(); distinct != 3*densityTestDensity {
			t.Errorf("expected distinct=%v, got %v", 3*densityTestDensity, distinct)
		}
	})

	// INT4 outer buckets sit at the int32 extremes rather than the DInt extremes.
	t.Run("INT4 outer buckets are excluded", func(t *testing.T) {
		buckets := densityTestBuckets()
		buckets[0].UpperBound = tree.NewDInt(math.MinInt32)
		buckets[3].UpperBound = tree.NewDInt(math.MaxInt32)
		h := &Histogram{}
		h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int4, buckets, 0 /* resolution */)
		c := constraint.ParseConstraint(&evalCtx, "/1: [/12 - /15]")
		if distinct := h.Filter(ctx, &c).DensityDistinctCount(); distinct != 3*densityTestDensity {
			t.Errorf("expected distinct=%v, got %v", 3*densityTestDensity, distinct)
		}
	})

	// Spread the same masses over a width of 1000, for a density of 0.011: a
	// width-3 span estimates 0.033 distinct values, capped below at one.
	t.Run("estimate is capped below at one", func(t *testing.T) {
		buckets := densityTestBuckets()
		buckets[2].UpperBound = tree.NewDInt(1010)
		h := &Histogram{}
		h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, buckets, 0 /* resolution */)
		c := constraint.ParseConstraint(&evalCtx, "/1: [/12 - /15]")
		if distinct := h.Filter(ctx, &c).DensityDistinctCount(); distinct != 1 {
			t.Errorf("expected distinct=1, got %v", distinct)
		}
	})

	// The density is measured at Init, so it survives a filter that empties the
	// histogram.
	t.Run("density survives an emptying filter", func(t *testing.T) {
		c := constraint.ParseConstraint(&evalCtx, "/1: [/100 - /103]")
		filtered := intHist.Filter(ctx, &c)
		if _, ok := filtered.avgDistinctValDensity(ctx); ok {
			t.Fatal("test is vacuous: filtered histogram still measures a density")
		}
		if distinct := filtered.Filter(ctx, &c).DensityDistinctCount(); distinct != 3*densityTestDensity {
			t.Errorf("expected distinct=%v, got %v", 3*densityTestDensity, distinct)
		}
	})

	t.Run("session var off", func(t *testing.T) {
		offEvalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
		h := &Histogram{}
		h.Init(ctx, &offEvalCtx, opt.ColumnID(1), types.Int, densityTestBuckets(), 0 /* resolution */)
		c := constraint.ParseConstraint(&offEvalCtx, "/1: [/12 - /15]")
		if distinct := h.Filter(ctx, &c).DensityDistinctCount(); distinct != 0 {
			t.Errorf("expected distinct=0, got %v", distinct)
		}
	})
}

func TestCanFilter(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	type testCase struct {
		constraint string
		canFilter  bool
		colIdx     int
	}

	// The histogram column ID is 1 for all test cases. In these cases,
	// CanFilter should only return true for constraints in which column ID 1
	// is part of the exact prefix or the first column after it. The results
	// do not depend on optimizer_use_histograms_for_multi_span_const_columns;
	// cases that do are in testDataConstCols below.
	testData := []testCase{
		{
			constraint: "/1: [/0 - /0]",
			canFilter:  true,
			colIdx:     0,
		},
		{
			constraint: "/2: [/0 - /0]",
			canFilter:  false,
		},
		{
			constraint: "/1: [/0 - /0] [/2 - /2]",
			canFilter:  true,
			colIdx:     0,
		},
		{
			constraint: "/1: [/3 - /20] [/22 - ]",
			canFilter:  true,
			colIdx:     0,
		},
		{
			constraint: "/1/2: [/0/3 - /0/3] [/2/3 - /2/3]",
			canFilter:  true,
			colIdx:     0,
		},
		{
			constraint: "/2/1: [/0/3 - /0/3] [/0/5 - /0/5]",
			canFilter:  true,
			colIdx:     1,
		},
		{
			constraint: "/2/-1: [/0/5 - /0/3] [/0/1 - /0/1]",
			canFilter:  true,
			colIdx:     1,
		},
		{
			constraint: "/2/3/1: [/0/3/NULL - /0/3/100] [/0/5/NULL - /0/5/100]",
			canFilter:  false,
		},
		{
			constraint: "/2/-3/1: [/0/5/NULL - /0/5/100] [/0/3/NULL - /0/3/100]",
			canFilter:  false,
		},
		{
			constraint: "/2/1/3: [/0/3/NULL - /0/3/100] [/0/3/200 - /0/3/300]",
			canFilter:  true,
			colIdx:     1,
		},
	}

	// Test cases in which column ID 1 lies beyond the exact prefix and can
	// only filter the histogram as a constant column, which requires
	// optimizer_use_histograms_for_multi_span_const_columns to be enabled.
	testDataConstCols := []testCase{
		// Column ID 1 is constrained to the same single value in every span.
		{
			constraint: "/2/1: [/0/3 - /0/3] [/1/3 - /1/3]",
			canFilter:  true,
			colIdx:     1,
		},
		{
			constraint: "/2/-1: [/0/3 - /0/3] [/2/3 - /2/3]",
			canFilter:  true,
			colIdx:     1,
		},
		{
			constraint: "/2/1/3: [/0/3/1 - /0/3/1] [/1/3/5 - /1/3/5]",
			canFilter:  true,
			colIdx:     1,
		},
		{
			constraint: "/2/3/1: [/0/1/5 - /0/1/5] [/0/2/5 - /0/2/5]",
			canFilter:  true,
			colIdx:     2,
		},
		// NULL counts as a constant value, matching the exact-prefix path.
		{
			constraint: "/2/1: [/0/NULL - /0/NULL] [/1/NULL - /1/NULL]",
			canFilter:  true,
			colIdx:     1,
		},
		// Column ID 1 is constrained to different values in different spans.
		{
			constraint: "/2/1: [/0/3 - /0/3] [/1/4 - /1/4]",
			canFilter:  false,
		},
		// The span is not restricted to a single value of column ID 2, so
		// column ID 1 can take on any value within the span, e.g., /0/100.
		{
			constraint: "/2/1: [/0/3 - /1/3]",
			canFilter:  false,
		},
	}

	h := Histogram{}
	h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, []cat.HistogramBucket{}, 0 /* resolution */)
	runTests := func(testData []testCase) {
		for _, tc := range testData {
			c := constraint.ParseConstraint(&evalCtx, tc.constraint)
			colIdx, _, ok := h.CanFilter(ctx, &c)
			if ok != tc.canFilter {
				t.Fatalf(
					"for constraint %s, expected canFilter=%v but found %v", tc.constraint, tc.canFilter, ok,
				)
			}
			if ok && colIdx != tc.colIdx {
				t.Fatalf(
					"for constraint %s, expected colIdx=%d but found %d", tc.constraint, tc.colIdx, colIdx,
				)
			}
		}
	}
	runTests(testData)

	// With the setting disabled, no constant column beyond the exact prefix
	// can filter the histogram.
	testDataConstColsDisabled := make([]testCase, len(testDataConstCols))
	for i, tc := range testDataConstCols {
		testDataConstColsDisabled[i] = testCase{constraint: tc.constraint, canFilter: false}
	}
	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanConstColumns = false
	runTests(testDataConstColsDisabled)

	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanConstColumns = true
	runTests(testDataConstCols)

	// Test cases in which column ID 1 is the first column after the prefix and
	// every span constrains it to the same range, which requires
	// optimizer_use_histograms_for_multi_span_range_columns to be enabled.
	testDataRangeCols := []testCase{
		// Unbounded above within each value of column ID 2.
		{
			constraint: "/2/1: [/0/3 - /0] [/1/3 - /1]",
			canFilter:  true,
			colIdx:     1,
		},
		// Unbounded below.
		{
			constraint: "/2/1: [/0 - /0/3] [/1 - /1/3]",
			canFilter:  true,
			colIdx:     1,
		},
		// Bounded on both sides.
		{
			constraint: "/2/1: [/0/3 - /0/8] [/1/3 - /1/8]",
			canFilter:  true,
			colIdx:     1,
		},
		// Descending column.
		{
			constraint: "/2/-1: [/0/8 - /0/3] [/1/8 - /1/3]",
			canFilter:  true,
			colIdx:     1,
		},
		// Trailing columns are part of the shared range.
		{
			constraint: "/2/1/3: [/0/3/7 - /0/8] [/1/3/7 - /1/8]",
			canFilter:  true,
			colIdx:     1,
		},
		// A constant column may precede the shared range column.
		{
			constraint: "/2/3/1: [/0/5/3 - /0/5] [/1/5/3 - /1/5]",
			canFilter:  true,
			colIdx:     2,
		},
		// The spans constrain column ID 1 to different ranges.
		{
			constraint: "/2/1: [/0/3 - /0] [/1/4 - /1]",
			canFilter:  false,
		},
		{
			constraint: "/2/1: [/0/3 - /0] [/1/3 - /1/8]",
			canFilter:  false,
		},
		{
			constraint: "/2/1/3: [/0/3/7 - /0/8] [/1/3/9 - /1/8]",
			canFilter:  false,
		},
		// Column ID 2 varies within the span, so column ID 1 can take on any
		// value within it.
		{
			constraint: "/2/1: [/0/3 - /1/8]",
			canFilter:  false,
		},
		// Column ID 1 is constrained to the same range in every span even
		// though column ID 3 before it varies. Without the setting, these
		// constraints cannot filter the histogram (see testData).
		{
			constraint: "/2/3/1: [/0/3/NULL - /0/3/100] [/0/5/NULL - /0/5/100]",
			canFilter:  true,
			colIdx:     2,
		},
		{
			constraint: "/2/-3/1: [/0/5/NULL - /0/5/100] [/0/3/NULL - /0/3/100]",
			canFilter:  true,
			colIdx:     2,
		},
	}

	// With the setting disabled, no shared range column beyond the exact prefix
	// can filter the histogram.
	testDataRangeColsDisabled := make([]testCase, len(testDataRangeCols))
	for i, tc := range testDataRangeCols {
		testDataRangeColsDisabled[i] = testCase{constraint: tc.constraint, canFilter: false}
	}
	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanRangeColumns = false
	runTests(testDataRangeColsDisabled)

	// Enabling the constant-column setting does not change the results for
	// columns admitted via the exact prefix.
	runTests(testData)

	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanRangeColumns = true
	runTests(testDataRangeCols)

	// Enabling the range-column setting does not change the results for
	// constant columns.
	runTests(testDataConstCols)
}

// TestFilterSharedRangeColumn verifies that filtering by a multi-span
// constraint whose spans share a range on the histogram column produces the
// same histogram as the single-span constraint with that range.
func TestFilterSharedRangeColumn(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanRangeColumns = true

	histData := []cat.HistogramBucket{
		{NumRange: 0, DistinctRange: 0, NumEq: 1, UpperBound: tree.NewDInt(1)},
		{NumRange: 3, DistinctRange: 2, NumEq: 3, UpperBound: tree.NewDInt(10)},
		{NumRange: 4, DistinctRange: 2, NumEq: 5, UpperBound: tree.NewDInt(25)},
		{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(30)},
		{NumRange: 40, DistinctRange: 7, NumEq: 35, UpperBound: tree.NewDInt(42)},
	}
	h := &Histogram{}
	h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, histData, 0 /* resolution */)

	testData := []struct {
		multiSpan  string
		singleSpan string
	}{
		{"/2/1: [/0/11 - /0] [/5/11 - /5]", "/1: [/11 - ]"},
		{"/2/1: [/0 - /0/24] [/5 - /5/24]", "/1: [ - /24]"},
		{"/2/1: [/0/11 - /0/24] [/5/11 - /5/24]", "/1: [/11 - /24]"},
		{"/2/1: [/0/50 - /0] [/5/50 - /5]", "/1: [/50 - ]"},
		{"/2/-1: [/0/24 - /0/11] [/5/24 - /5/11]", "/-1: [/24 - /11]"},
		{"/2/1/3: [/0/11/7 - /0/24] [/5/11/7 - /5/24]", "/1/3: [/11/7 - /24]"},
		{"/2/3/1: [/0/5/11 - /0/5] [/9/5/11 - /9/5]", "/1: [/11 - ]"},
	}
	for _, tc := range testData {
		multi := constraint.ParseConstraint(&evalCtx, tc.multiSpan)
		single := constraint.ParseConstraint(&evalCtx, tc.singleSpan)
		if _, _, ok := h.CanFilter(ctx, &multi); !ok {
			t.Fatalf("expected %s to filter the histogram", tc.multiSpan)
		}
		got, want := h.Filter(ctx, &multi), h.Filter(ctx, &single)
		if got.String() != want.String() {
			t.Errorf("filtering by %s:\n%s\ndiffers from filtering by %s:\n%s",
				tc.multiSpan, got, tc.singleSpan, want)
		}
		gotUB, gotLB := got.TightBounds()
		wantUB, wantLB := want.TightBounds()
		if gotUB != wantUB || gotLB != wantLB {
			t.Errorf("tight bounds for %s (%v, %v) differ from %s (%v, %v)",
				tc.multiSpan, gotUB, gotLB, tc.singleSpan, wantUB, wantLB)
		}
	}
}

func TestHistogram(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	// Enable filtering by constant columns beyond the exact prefix, needed by
	// the constant-column test cases below. The setting has no effect on
	// columns admitted via the exact prefix, so it is safe to enable for all
	// cases.
	evalCtx.SessionData().OptimizerUseHistogramsForMultiSpanConstColumns = true

	//   0  1  3  3   4  5   0  0   40  35
	// <--- 1 --- 10 --- 25 --- 30 ---- 42
	histData := []cat.HistogramBucket{
		{NumRange: 0, DistinctRange: 0, NumEq: 1, UpperBound: tree.NewDInt(1)},
		{NumRange: 3, DistinctRange: 2, NumEq: 3, UpperBound: tree.NewDInt(10)},
		{NumRange: 4, DistinctRange: 2, NumEq: 5, UpperBound: tree.NewDInt(25)},
		{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(30)},
		{NumRange: 40, DistinctRange: 7, NumEq: 35, UpperBound: tree.NewDInt(42)},
	}
	h := &Histogram{}
	h.Init(ctx, &evalCtx, opt.ColumnID(1), types.Int, histData, 0 /* resolution */)
	count, expected := h.ValuesCount(), float64(91)
	if count != expected {
		t.Fatalf("expected %f but found %f", expected, count)
	}
	maxDistinct, expected := h.maxDistinctValuesCount(), float64(22)
	if maxDistinct != expected {
		t.Fatalf("expected %f but found %f", expected, maxDistinct)
	}
	distinct, expected := h.DistinctValuesCount(), float64(15)
	if distinct != expected {
		t.Fatalf("expected %f but found %f", expected, distinct)
	}
	maxFrequency, expected := h.MaxFrequency(false /* ignoreNulls */), float64(35)
	if maxFrequency != expected {
		t.Fatalf("expected %f but found %f", expected, maxFrequency)
	}

	testData := []struct {
		constraint   string
		buckets      []cat.HistogramBucket
		count        float64
		maxDistinct  float64
		distinct     float64
		maxFrequency float64
	}{
		{
			constraint:   "/1: [/0 - /0]",
			buckets:      nil,
			count:        0,
			maxDistinct:  0,
			distinct:     0,
			maxFrequency: 0,
		},
		{
			constraint:   "/1: [/50 - /100]",
			buckets:      nil,
			count:        0,
			maxDistinct:  0,
			distinct:     0,
			maxFrequency: 0,
		},
		{
			constraint: "/1: [ - /1] [/11 - /24] [/30 - /45]",
			//   0  1  0  0   3.7143 0.28571 0  0   40  35
			// <--- 1 --- 10 --------- 24 ----- 30 ---- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 1, DistinctRange: 0, UpperBound: tree.NewDInt(1)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
				{NumRange: 3.71, NumEq: 0.29, DistinctRange: 1.86, UpperBound: tree.NewDInt(24)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 40, NumEq: 35, DistinctRange: 7, UpperBound: tree.NewDInt(42)},
			},
			count:        80,
			maxDistinct:  17,
			distinct:     11.14,
			maxFrequency: 35,
		},
		{
			constraint: "/1: [/5 - /10] [/15 - /32] [/34 - /36] [/38 - ]",
			//   0  0  1.875  3   0  0   2.8571  5   0  0   3.6364 3.6364 0  0   7.2727 3.6364 0  0   14.545  35
			// <--- 4 ------- 10 --- 14 -------- 25 --- 30 --------- 32 ---- 33 --------- 36 ---- 37 -------- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(4)},
				{NumRange: 1.88, NumEq: 3, DistinctRange: 1.25, UpperBound: tree.NewDInt(10)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(14)},
				{NumRange: 2.86, NumEq: 5, DistinctRange: 1.43, UpperBound: tree.NewDInt(25)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 3.64, NumEq: 3.64, DistinctRange: 0.64, UpperBound: tree.NewDInt(32)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(33)},
				{NumRange: 7.27, NumEq: 3.64, DistinctRange: 1.27, UpperBound: tree.NewDInt(36)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(37)},
				{NumRange: 14.55, NumEq: 35, DistinctRange: 2.55, UpperBound: tree.NewDInt(42)},
			},
			count:        80.46,
			maxDistinct:  16.73,
			distinct:     12.13,
			maxFrequency: 35,
		},
		{
			constraint: "/1: [ - /41]",
			//   0  1  3  3   4  5   0  0   36.364 3.6364
			// <--- 1 --- 10 --- 25 --- 30 --------- 41 -
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 1, DistinctRange: 0, UpperBound: tree.NewDInt(1)},
				{NumRange: 3, NumEq: 3, DistinctRange: 2, UpperBound: tree.NewDInt(10)},
				{NumRange: 4, NumEq: 5, DistinctRange: 2, UpperBound: tree.NewDInt(25)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 36.36, NumEq: 3.64, DistinctRange: 6.36, UpperBound: tree.NewDInt(41)},
			},
			count:        56,
			maxDistinct:  21,
			distinct:     14.36,
			maxFrequency: 5,
		},
		{
			constraint: "/1: [/1 - ]",
			//   0  1  3  3   4  5   0  0   40  35
			// <--- 1 --- 10 --- 25 --- 30 ---- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 1, DistinctRange: 0, UpperBound: tree.NewDInt(1)},
				{NumRange: 3, NumEq: 3, DistinctRange: 2, UpperBound: tree.NewDInt(10)},
				{NumRange: 4, NumEq: 5, DistinctRange: 2, UpperBound: tree.NewDInt(25)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 40, NumEq: 35, DistinctRange: 7, UpperBound: tree.NewDInt(42)},
			},
			count:        91,
			maxDistinct:  22,
			distinct:     15,
			maxFrequency: 35,
		},
		{
			constraint: "/1: [/40 - /40]",
			//   0 5.7143
			// <---- 40 -
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 5.71, DistinctRange: 0, UpperBound: tree.NewDInt(40)},
			},
			count:        5.71,
			maxDistinct:  1,
			distinct:     1,
			maxFrequency: 5.71,
		},
		{
			constraint: "/1: [/0 - /100]",
			//   0  1  3  3   4  5   0  0   40  35
			// <--- 1 --- 10 --- 25 --- 30 ---- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, DistinctRange: 0, NumEq: 1, UpperBound: tree.NewDInt(1)},
				{NumRange: 3, DistinctRange: 2, NumEq: 3, UpperBound: tree.NewDInt(10)},
				{NumRange: 4, DistinctRange: 2, NumEq: 5, UpperBound: tree.NewDInt(25)},
				{NumRange: 0, DistinctRange: 0, NumEq: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 40, DistinctRange: 7, NumEq: 35, UpperBound: tree.NewDInt(42)},
			},
			count:        91,
			maxDistinct:  22,
			distinct:     15,
			maxFrequency: 35,
		},

		// Tests with multiple columns.
		{
			constraint: "/1/2: [ - /1/3] [/11 - /24/3] [/30 - /45/3]",
			//   0  1  0  0   3.7143 0.28571 0  0   40  35
			// <--- 1 --- 10 --------- 24 ----- 30 ---- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 1, DistinctRange: 0, UpperBound: tree.NewDInt(1)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
				{NumRange: 3.71, NumEq: 0.29, DistinctRange: 1.86, UpperBound: tree.NewDInt(24)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 40, NumEq: 35, DistinctRange: 7, UpperBound: tree.NewDInt(42)},
			},
			count:        80,
			maxDistinct:  17,
			distinct:     11.14,
			maxFrequency: 35,
		},
		{
			constraint: "/2/1: [/3 - /3/1] [/3/11 - /3/24] [/3/30 - /3/45]",
			//   0  1  0  0   3.7143 0.28571 0  0   40  35
			// <--- 1 --- 10 --------- 24 ----- 30 ---- 42
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 1, DistinctRange: 0, UpperBound: tree.NewDInt(1)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
				{NumRange: 3.71, NumEq: 0.29, DistinctRange: 1.86, UpperBound: tree.NewDInt(24)},
				{NumRange: 0, NumEq: 0, DistinctRange: 0, UpperBound: tree.NewDInt(30)},
				{NumRange: 40, NumEq: 35, DistinctRange: 7, UpperBound: tree.NewDInt(42)},
			},
			count:        80,
			maxDistinct:  17,
			distinct:     11.14,
			maxFrequency: 35,
		},
		{
			constraint: "/2/1/3: [/1/40/2 - /1/40/3]",
			//   0 5.7143
			// <---- 40 -
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 5.71, DistinctRange: 0, UpperBound: tree.NewDInt(40)},
			},
			count:        5.71,
			maxDistinct:  1,
			distinct:     1,
			maxFrequency: 5.71,
		},
		{
			constraint: "/2/1/3: [/1/40/2 - /1/40/2] [/1/40/4 - /1/40/4] [/1/40/6 - /1/40/6]",
			//   0 5.7143
			// <---- 40 -
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 5.71, DistinctRange: 0, UpperBound: tree.NewDInt(40)},
			},
			count:        5.71,
			maxDistinct:  1,
			distinct:     1,
			maxFrequency: 5.71,
		},
		// The histogram column is beyond the exact prefix but is constrained
		// to the same single value in every span, so the result is the same
		// as filtering with a single-column, single-value constraint.
		{
			constraint: "/2/1: [/0/40 - /0/40] [/2/40 - /2/40]",
			//   0 5.7143
			// <---- 40 -
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 5.71, DistinctRange: 0, UpperBound: tree.NewDInt(40)},
			},
			count:        5.71,
			maxDistinct:  1,
			distinct:     1,
			maxFrequency: 5.71,
		},
		{
			constraint: "/2/1: [/1/25 - /1/25] [/3/25 - /3/25]",
			//   0  5
			// <--- 25
			buckets: []cat.HistogramBucket{
				{NumRange: 0, NumEq: 5, DistinctRange: 0, UpperBound: tree.NewDInt(25)},
			},
			count:        5,
			maxDistinct:  1,
			distinct:     1,
			maxFrequency: 5,
		},
		// The histogram column is constrained to NULL in every span, which
		// filters the same as the single-column constraint /1: [/NULL - /NULL].
		// The histogram has no NULL bucket, so the result is empty.
		{
			constraint:   "/2/1: [/0/NULL - /0/NULL] [/2/NULL - /2/NULL]",
			buckets:      nil,
			count:        0,
			maxDistinct:  0,
			distinct:     0,
			maxFrequency: 0,
		},
	}

	for i := range testData {
		c := constraint.ParseConstraint(&evalCtx, testData[i].constraint)
		ascAndDesc := []constraint.Constraint{c, makeDescConstraint(&c)}

		// Make sure all test cases work with both ascending and descending columns.
		for _, c := range ascAndDesc {
			if _, _, ok := h.CanFilter(ctx, &c); !ok {
				t.Fatalf("constraint %s cannot filter histogram %v", c.String(), *h)
			}
			filtered := h.Filter(ctx, &c)
			count := roundVal(filtered.ValuesCount())
			if testData[i].count != count {
				t.Fatalf("expected %f but found %f", testData[i].count, count)
			}
			maxDistinct := roundVal(filtered.maxDistinctValuesCount())
			if testData[i].maxDistinct != maxDistinct {
				t.Fatalf("expected %f but found %f", testData[i].maxDistinct, maxDistinct)
			}
			distinct := roundVal(filtered.DistinctValuesCount())
			if testData[i].distinct != distinct {
				t.Fatalf("expected %f but found %f", testData[i].distinct, distinct)
			}
			maxFrequency := roundVal(filtered.MaxFrequency(false /* ignoreNulls */))
			if testData[i].maxFrequency != maxFrequency {
				t.Fatalf("expected %f but found %f", testData[i].maxFrequency, maxFrequency)
			}
			roundHistogram(filtered)
			if !reflect.DeepEqual(testData[i].buckets, filtered.buckets) {
				t.Fatalf("expected %v but found %v", testData[i].buckets, filtered.buckets)
			}
		}
	}
}

func TestFilterBucket(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	keyCtx := constraint.KeyContext{Ctx: ctx, EvalCtx: &evalCtx}
	col := opt.ColumnID(1)

	type testCase struct {
		span     string
		expected *cat.HistogramBucket
		isError  bool
	}

	runTestCase := func(
		h *Histogram, span *constraint.Span, desc bool, colOffset int,
	) (actual *cat.HistogramBucket, err error) {
		defer func() {
			// Any errors will be propagated as panics.
			if r := recover(); r != nil {
				if e, ok := r.(error); ok {
					err = e
					return
				}
				panic(r)
			}
		}()

		keyCtx.Columns.InitSingle(opt.MakeOrderingColumn(col, desc))
		var iter histogramIter
		iter.init(h, desc)

		// All test cases have two buckets. The first bucket is empty and used to
		// mark the lower bound of the second bucket. Set the iterator to point to
		// the second bucket.
		iter.setIdx(1)
		b := getFilteredBucket(&iter, &keyCtx, span, colOffset)
		roundBucket(&b)
		return &b, nil
	}

	runTest := func(h *Histogram, testData []testCase, colOffset int, typs ...types.Family) {
		for _, testCase := range testData {
			span := constraint.ParseSpan(&evalCtx, testCase.span, typs...)
			ascAndDesc := []constraint.Span{span, makeDescSpan(&span)}

			// Make sure all test cases work with both ascending and descending columns.
			for i, span := range ascAndDesc {
				actual, err := runTestCase(h, &span, i == 1 /* desc */, colOffset)
				if err != nil && !testCase.isError {
					t.Fatalf("for span %s got error %v", testCase.span, err)
				} else if err == nil {
					if testCase.isError {
						t.Fatalf("for span %s expected an error", testCase.span)
					}
					if !reflect.DeepEqual(testCase.expected, actual) {
						t.Errorf("for span %s exected %v but found %v", testCase.span, testCase.expected, actual)
					}
				}
			}
		}
	}

	// Each of the tests below have a histogram with two buckets. The first
	// bucket is empty and simply used to mark the lower bound of the second
	// bucket.
	//
	// getPrevUpperBound is used to find the upper bound of the first bucket so
	// that the lower bound of the second bucket will equal upperBound.Next().
	getPrevUpperBound := func(lowerBound tree.Datum) tree.Datum {
		res, ok := lowerBound.Prev(ctx, &evalCtx)
		if !ok {
			res = lowerBound
		}
		return res
	}

	t.Run("int", func(t *testing.T) {
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(tree.NewDInt(0))},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDInt(10)},
		}}
		testData := []testCase{
			{
				span:     "[/0 - /0]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(0)},
			},
			{
				span:     "[/0 - /5]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 5, DistinctRange: 5, UpperBound: tree.NewDInt(5)},
			},
			{
				span:     "[/2 - /9]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 7, DistinctRange: 7, UpperBound: tree.NewDInt(9)},
			},
			{
				span:     "[/2 - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 8, DistinctRange: 8, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10 - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:    "[/20 - /30]",
				isError: true,
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.IntFamily)
	})

	t.Run("float", func(t *testing.T) {
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(tree.NewDFloat(0))},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDFloat(10)},
		}}
		testData := []testCase{
			{
				span:     "[/0 - /0]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDFloat(0)},
			},
			{
				span:     "(/0 - /5]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 5, DistinctRange: 5, UpperBound: tree.NewDFloat(5)},
			},
			{
				span:     "[/2.5 - /9)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 6.5, DistinctRange: 6.5, UpperBound: tree.NewDFloat(9)},
			},
			{
				span:     "[/2 - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 8, DistinctRange: 8, UpperBound: tree.NewDFloat(10)},
			},
			{
				span:     "[/10 - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDFloat(10)},
			},
			{
				span:    "[/10 - /20]",
				isError: true,
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.FloatFamily)
	})

	t.Run("decimal", func(t *testing.T) {
		upperBound, err := tree.ParseDDecimal("10")
		if err != nil {
			t.Fatal(err)
		}
		lowerBound, err := tree.ParseDDecimal("0")
		if err != nil {
			t.Fatal(err)
		}
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(lowerBound)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: upperBound},
		}}

		ub1, err := tree.ParseDDecimal("9")
		if err != nil {
			t.Fatal(err)
		}
		ub2, err := tree.ParseDDecimal("10.00")
		if err != nil {
			t.Fatal(err)
		}

		testData := []testCase{
			{
				span:     "[/2.50 - /9)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 6.5, DistinctRange: 6.5, UpperBound: ub1},
			},
			{
				span:     "[/2 - /10.00]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 8, DistinctRange: 8, UpperBound: ub2},
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.DecimalFamily)
	})

	t.Run("date", func(t *testing.T) {
		upperBound, _, err := tree.ParseDDate(&evalCtx, "2019-08-01")
		if err != nil {
			t.Fatal(err)
		}
		lowerBound, _, err := tree.ParseDDate(&evalCtx, "2019-07-01")
		if err != nil {
			t.Fatal(err)
		}
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(lowerBound)},
			{NumEq: 1, NumRange: 62, DistinctRange: 31, UpperBound: upperBound},
		}}

		ub1, _, err := tree.ParseDDate(&evalCtx, "2019-07-02")
		if err != nil {
			t.Fatal(err)
		}

		testData := []testCase{
			{
				span:     "[/2019-07-01 - /2019-07-02]",
				expected: &cat.HistogramBucket{NumEq: 2, NumRange: 2, DistinctRange: 1, UpperBound: ub1},
			},
			{
				span:     "[/2019-07-05 - /2019-08-01]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 54, DistinctRange: 27, UpperBound: upperBound},
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.DateFamily)
	})

	t.Run("timestamp", func(t *testing.T) {
		upperBound, _, err := tree.ParseDTimestamp(&evalCtx, "2019-08-01 12:00:00.000000", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		lowerBound, _, err := tree.ParseDTimestamp(&evalCtx, "2019-07-01 12:00:00.000000", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(lowerBound)},
			{NumEq: 1, NumRange: 62, DistinctRange: 31, UpperBound: upperBound},
		}}

		ub1, _, err := tree.ParseDTimestamp(&evalCtx, "2019-07-02 00:00:00.000000", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}

		testData := []testCase{
			{
				span:     "[/2019-07-01 12:00:00.000000 - /2019-07-02 00:00:00.000000)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 1, DistinctRange: 0.5, UpperBound: ub1},
			},
			{
				span:     "[/2019-07-05 12:00:00.000000 - /2019-08-01 12:00:00.000000)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 54, DistinctRange: 27, UpperBound: upperBound},
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.TimestampFamily)
	})

	t.Run("time", func(t *testing.T) {
		upperBound, _, err := tree.ParseDTime(&evalCtx, "05:00:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		lowerBound, _, err := tree.ParseDTime(&evalCtx, "04:00:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		h := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(lowerBound)},
			{NumEq: 1, NumRange: 62, DistinctRange: 31, UpperBound: upperBound},
		}}

		ub1, _, err := tree.ParseDTime(&evalCtx, "04:15:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}

		testData := []testCase{
			{
				span:     "[/04:00:00 - /04:15:00]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 15.5, DistinctRange: 7.75, UpperBound: ub1},
			},
			{
				span:     "[/04:30:00 - /05:00:00]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 31, DistinctRange: 15.5, UpperBound: upperBound},
			},
		}

		runTest(h, testData, 0 /* colOffset */, types.TimeFamily)
	})

	t.Run("timetz", func(t *testing.T) {
		upperBound1, _, err := tree.ParseDTimeTZ(&evalCtx, "05:00:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		lowerBound1, _, err := tree.ParseDTimeTZ(&evalCtx, "04:00:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		h1 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(lowerBound1)},
			{NumEq: 1, NumRange: 62, DistinctRange: 31, UpperBound: upperBound1},
		}}

		ub1, _, err := tree.ParseDTimeTZ(&evalCtx, "04:15:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}

		testData1 := []testCase{
			{
				span:     "[/04:00:00 - /04:15:00]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 15.5, DistinctRange: 7.75, UpperBound: ub1},
			},
			{
				span:     "[/04:30:00 - /05:00:00]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 31, DistinctRange: 15.5, UpperBound: upperBound1},
			},
			{
				span:     "[/06:30:00+02:00:00 - /05:00:00]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 31, DistinctRange: 15.5, UpperBound: upperBound1},
			},
			{
				span:     "[/08:30:00+04:00:00 - /05:00:00]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 31, DistinctRange: 15.5, UpperBound: upperBound1},
			},
		}

		// This test distinguishes between values that have the same time but
		// different offsets.
		upperBound2, _, err := tree.ParseDTimeTZ(&evalCtx, "05:00:00.000001", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}
		h2 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: upperBound1},
			{NumEq: 1, NumRange: 10000, DistinctRange: 1000, UpperBound: upperBound2},
		}}

		ub2, _, err := tree.ParseDTimeTZ(&evalCtx, "20:59:00.000001+15:59:00", time.Microsecond)
		if err != nil {
			t.Fatal(err)
		}

		testData2 := []testCase{
			{
				span:     "[/05:00:00.000001 - /05:00:00.000001]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 0, DistinctRange: 0, UpperBound: upperBound2},
			},
			{
				span:     "[/07:00:00.000001+02:00:00 - /05:00:00.000001]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 625.65, DistinctRange: 62.57, UpperBound: upperBound2},
			},
			{
				span:     "[/09:00:00.000001+04:00:00 - /05:00:00.000001]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 1251.3, DistinctRange: 125.13, UpperBound: upperBound2},
			},
			{
				span:     "[/04:59:59-00:00:01 - /20:59:00.000001+15:59:00]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 5000, DistinctRange: 500, UpperBound: ub2},
			},
			{
				span:     "[/20:59:00.000001+15:59:00 - /05:00:00.000001]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 5000, DistinctRange: 500, UpperBound: upperBound2},
			},
			{
				span:     "[/04:59:58-00:00:02 - /05:00:00.000001]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 9999.91, DistinctRange: 999.99, UpperBound: upperBound2},
			},
		}

		runTest(h1, testData1, 0 /* colOffset */, types.TimeTZFamily)
		runTest(h2, testData2, 0 /* colOffset */, types.TimeTZFamily)
	})

	t.Run("string-bytes", func(t *testing.T) {
		typesToTest := []struct {
			family        types.Family
			createDatumFn func(string) tree.Datum
		}{
			{
				family:        types.StringFamily,
				createDatumFn: func(s string) tree.Datum { return tree.NewDString(s) },
			},
			{
				family:        types.BytesFamily,
				createDatumFn: func(s string) tree.Datum { return tree.NewDBytes(tree.DBytes(s)) },
			},
		}
		for _, typ := range typesToTest {
			h1 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
				{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(typ.createDatumFn("bear"))},
				{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: typ.createDatumFn("bobcat")},
			}}
			h2 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
				{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(typ.createDatumFn("a"))},
				{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: typ.createDatumFn("c")},
			}}
			h3 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
				{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(typ.createDatumFn("aaaaaaaaaaaa"))},
				{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: typ.createDatumFn("cccccccccccc")},
			}}

			t1 := []testCase{
				{
					span:     "[/bluejay - /boar]",
					expected: &cat.HistogramBucket{NumEq: 0, NumRange: 2.92, DistinctRange: 2.92, UpperBound: typ.createDatumFn("boar")},
				},
				{
					span:     "[/beer - /bobcat]",
					expected: &cat.HistogramBucket{NumEq: 5, NumRange: 9.98, DistinctRange: 9.98, UpperBound: typ.createDatumFn("bobcat")},
				},
			}

			t2 := []testCase{
				// Within the CRDB encoding, all null bytes are followed by an escape byte,
				// (255) which are left in for the rangeAfter calculations. For this
				// reason, the resulting NumRange is slightly lower than expected at 4.99
				// instead of 5.
				{
					span:     "[/a\x00 - /b]",
					expected: &cat.HistogramBucket{NumEq: 0, NumRange: 4.99, DistinctRange: 4.99, UpperBound: typ.createDatumFn("b")},
				},
				{
					span:     "[/as - /b]",
					expected: &cat.HistogramBucket{NumEq: 0, NumRange: 2.76, DistinctRange: 2.76, UpperBound: typ.createDatumFn("b")},
				},
				{
					span:     "[/as - /c]",
					expected: &cat.HistogramBucket{NumEq: 5, NumRange: 7.77, DistinctRange: 7.77, UpperBound: typ.createDatumFn("c")},
				},
				{
					span:     "[/bs - /c]",
					expected: &cat.HistogramBucket{NumEq: 5, NumRange: 2.76, DistinctRange: 2.76, UpperBound: typ.createDatumFn("c")},
				},
			}

			// The initial 8 bytes for lowerBound and upperBound of the span is the same.
			// Hence, the resulting NumRange/DistinctRange should be 0, as rangeAfter
			// only considers the first 8 bytes of the bounds.
			t3 := []testCase{
				{
					span:     "[/aaaaaaaabbbb - /aaaaaaaacccc]",
					expected: &cat.HistogramBucket{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: typ.createDatumFn("aaaaaaaacccc")},
				},
			}

			runTest(h1, t1, 0 /* colOffset */, typ.family)
			runTest(h2, t2, 0 /* colOffset */, typ.family)
			runTest(h3, t3, 0 /* colOffset */, typ.family)
		}
	})

	t.Run("uuid", func(t *testing.T) {
		l1, err := tree.ParseDUuidFromString("2189ad07-52f2-4d60-83e8-4a8347fef718")
		if err != nil {
			t.Fatal(err)
		}
		u1, err := tree.ParseDUuidFromString("4589ad07-52f2-4d60-83e8-4a8347fef718")
		if err != nil {
			t.Fatal(err)
		}
		l2, err := tree.ParseDUuidFromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		if err != nil {
			t.Fatal(err)
		}
		u2, err := tree.ParseDUuidFromString("cccccccc-cccc-cccc-cccc-cccccccccccc")
		if err != nil {
			t.Fatal(err)
		}
		u3, err := tree.ParseDUuidFromString("4289ad07-52f2-4d60-83e8-4a8347fef718")
		if err != nil {
			t.Fatal(err)
		}

		h1 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(l1)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u1},
		}}
		h2 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(l2)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u2},
		}}

		t1 := []testCase{
			{
				span:     "[/3189ad07-52f2-4d60-83e8-4a8347fef718 - /4289ad07-52f2-4d60-83e8-4a8347fef718]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 4.72, DistinctRange: 4.72, UpperBound: u3},
			},
			{
				span:     "[/3189ad07-52f2-4d60-83e8-4a8347fef718 - /4589ad07-52f2-4d60-83e8-4a8347fef718]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 5.56, DistinctRange: 5.56, UpperBound: u1},
			},
		}

		t2 := []testCase{
			{
				span:     "[/bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb - /cccccccc-cccc-cccc-cccc-cccccccccccc]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 5, DistinctRange: 5, UpperBound: u2},
			},
			{
				span:     "[/b3333333-aaaa-aaaa-aaaa-aaaaaaaaaaaa - /cccccccc-cccc-cccc-cccc-cccccccccccc]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 7.5, DistinctRange: 7.5, UpperBound: u2},
			},
		}

		runTest(h1, t1, 0 /* colOffset */, types.UuidFamily)
		runTest(h2, t2, 0 /* colOffset */, types.UuidFamily)
	})

	t.Run("inet", func(t *testing.T) {
		l1, err := tree.ParseDIPAddrFromINetString("0.0.0.0")
		if err != nil {
			t.Fatal(err)
		}
		u1, err := tree.ParseDIPAddrFromINetString("255.255.255.255")
		if err != nil {
			t.Fatal(err)
		}
		l2, err := tree.ParseDIPAddrFromINetString("0:0:0:0:0:0:0:0")
		if err != nil {
			t.Fatal(err)
		}
		u2, err := tree.ParseDIPAddrFromINetString("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")
		if err != nil {
			t.Fatal(err)
		}
		u3, err := tree.ParseDIPAddrFromINetString("0:0:0:0:ffff:ffff:ffff:ffff")
		if err != nil {
			t.Fatal(err)
		}
		h1 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(l1)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u1},
		}}
		h2 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(l2)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u2},
		}}
		h3 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(l1)},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u2},
		}}

		t1 := []testCase{
			{
				span:     "[/128.128.128.128 - /255.255.255.255]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 5, DistinctRange: 5, UpperBound: u1},
			},
			{
				span:     "[/63.63.63.63 - /255.255.255.255]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 7.56, DistinctRange: 7.56, UpperBound: u1},
			},
		}
		t2 := []testCase{
			{
				span:     "[/7777:7777:7777:7777:7777:7777:7777:7777 - /ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 5.35, DistinctRange: 5.35, UpperBound: u2},
			},
			{
				span:     "[/3333:3333:3333:3333:3333:3333:3333:3333 - /ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 8.03, DistinctRange: 8.03, UpperBound: u2},
			},
		}
		t3 := []testCase{
			// Due to the large address space of IPV6, when the lower bound (IPV4) is
			// updated, but the upper bound (IPV6) stays the same, there is no
			// difference in the range estimate.
			{
				span:     "[/255.255.255.255 - /ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: u2},
			},
			// The dominant factor in the range difference between IPV4 & IPV6 is the
			// family-tag/mask which make up the first 2 bytes of the CRDB encoding.
			// Hence, there is still a very minor difference in NumRange even when the
			// upperbound is updated.
			{
				span:     "[/0.0.0.0 - /0000:0000:0000:0000:ffff:ffff:ffff:ffff]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 9.92, DistinctRange: 9.92, UpperBound: u3},
			},
		}

		runTest(h1, t1, 0 /* colOffset */, types.INetFamily)
		runTest(h2, t2, 0 /* colOffset */, types.INetFamily)
		runTest(h3, t3, 0 /* colOffset */, types.INetFamily)
	})

	t.Run("multi-col", func(t *testing.T) {
		h1 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(tree.NewDInt(0))},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDInt(10)},
		}}
		t1 := []testCase{
			{
				span:     "[/0 - /5/foo)",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 5, DistinctRange: 5, UpperBound: tree.NewDInt(5)},
			},
			{
				span:     "(/2/foo - /9]",
				expected: &cat.HistogramBucket{NumEq: 1, NumRange: 7, DistinctRange: 7, UpperBound: tree.NewDInt(9)},
			},
			{
				span:     "[/2 - /10/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 8, DistinctRange: 8, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10/ - /10/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "(/10/foo - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10/ - /10/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10/foo - /10]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10/bar - /10/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "(/10/bar - /10/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "[/10/bar - /10/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
			{
				span:     "(/10/bar - /10/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDInt(10)},
			},
		}

		h2 := &Histogram{evalCtx: &evalCtx, col: col, buckets: []cat.HistogramBucket{
			{NumEq: 0, NumRange: 0, DistinctRange: 0, UpperBound: getPrevUpperBound(tree.NewDString("a"))},
			{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDString("c")},
		}}
		t2 := []testCase{
			{
				span:     "[/0/a\x00 - /0/b/foo)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 4.99, DistinctRange: 4.99, UpperBound: tree.NewDString("b")},
			},
			{
				span:     "(/0/a\x00/foo - /0/b]",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 4.99, DistinctRange: 4.99, UpperBound: tree.NewDString("b")},
			},
			{
				span:     "(/0/a\x00/foo - /0/c)",
				expected: &cat.HistogramBucket{NumEq: 0, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "(/0/a\x00/foo - /0/c]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/a\x00 - /0/c/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 10, DistinctRange: 10, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/c/ - /0/c/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "(/0/c/foo - /0/c]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/c/ - /0/c/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/c/foo - /0/c]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/c/bar - /0/c/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "(/0/c/bar - /0/c/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "[/0/c/bar - /0/c/foo]",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
			{
				span:     "(/0/c/bar - /0/c/foo)",
				expected: &cat.HistogramBucket{NumEq: 5, NumRange: 0, DistinctRange: 0, UpperBound: tree.NewDString("c")},
			},
		}

		runTest(h1, t1, 0 /* colOffset */)
		runTest(h2, t2, 1 /* colOffset */)
	})

}

// makeDescSpan makes an equivalent version of s in which the start and end
// keys are swapped.
func makeDescSpan(s *constraint.Span) constraint.Span {
	var desc constraint.Span
	desc.Init(s.EndKey(), s.EndBoundary(), s.StartKey(), s.StartBoundary())
	return desc
}

// makeDescConstraint makes an equivalent version of c in which all columns
// are descending.
func makeDescConstraint(c *constraint.Constraint) constraint.Constraint {
	var desc constraint.Constraint

	// Negate all the columns.
	cols := make([]opt.OrderingColumn, c.Columns.Count())
	for i := range cols {
		cols[i] = -c.Columns.Get(i)
	}
	desc.Columns.Init(cols)

	// Add all the spans in reverse order, with their start and end keys
	// swapped.
	desc.Spans.Alloc(c.Spans.Count())
	for i := c.Spans.Count() - 1; i >= 0; i-- {
		s := makeDescSpan(c.Spans.Get(i))
		desc.Spans.Append(&s)
	}

	return desc
}

// Round all values to two decimal places.
func roundVal(val float64) float64 {
	return math.Round(val*100.0) / 100.0
}

func roundBucket(b *cat.HistogramBucket) {
	b.NumRange = roundVal(b.NumRange)
	b.NumEq = roundVal(b.NumEq)
	b.DistinctRange = roundVal(b.DistinctRange)
}

func roundHistogram(h *Histogram) {
	for i := range h.buckets {
		roundBucket(&h.buckets[i])
	}
}

// BenchmarkHistogram measures the performance of various common props.Histogram
// operations.
func BenchmarkHistogram(b *testing.B) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	typs := []*types.T{
		types.Int,
		types.Float,
		types.String,
		types.IntArray,
		types.StringArray,
	}

	bucketCounts := []int{
		0,
		2,
		20,
		200,
		2000,
	}

	var makeDatum func(*types.T, int) tree.Datum
	makeDatum = func(t *types.T, i int) tree.Datum {
		switch t.Family() {
		case types.IntFamily:
			return tree.NewDInt(tree.DInt(i))
		case types.FloatFamily:
			return tree.NewDFloat(tree.DFloat(i))
		case types.StringFamily:
			return tree.NewDString(strconv.Itoa(i * 2))
		case types.ArrayFamily:
			arr := tree.NewDArrayFromDatums(
				t.ArrayContents(), tree.Datums{makeDatum(t.ArrayContents(), i)},
			)
			return arr
		}
		panic(errors.AssertionFailedf("unsupported type"))
	}

	makeBuckets := func(t *types.T, bucketCount int) []cat.HistogramBucket {
		buckets := make([]cat.HistogramBucket, bucketCount)
		for i := range buckets {
			buckets[i].NumEq = float64(i)
			buckets[i].NumRange = float64(i)
			buckets[i].DistinctRange = float64(i)
			buckets[i].UpperBound = makeDatum(t, i*2)
		}
		return buckets
	}

	makeConstraint := func(t *types.T, bucketCount int) *constraint.Constraint {
		endKey := constraint.MakeKey(makeDatum(t, bucketCount))
		var s constraint.Span
		s.Init(constraint.EmptyKey, constraint.IncludeBoundary, endKey, constraint.ExcludeBoundary)
		var c constraint.Constraint
		c.Columns.InitSingle(1)
		c.Spans.InitSingleSpan(&s)
		return &c
	}

	for _, typ := range typs {
		b.Run(typ.Name(), func(b *testing.B) {
			for _, bucketCount := range bucketCounts {
				b.Run(fmt.Sprintf("buckets=%v", bucketCount), func(b *testing.B) {
					h := Histogram{}
					h.Init(ctx, &evalCtx, opt.ColumnID(1), typ, makeBuckets(typ, bucketCount), 0 /* resolution */)
					c := makeConstraint(typ, bucketCount)
					b.Run("DistinctValuesCount", func(b *testing.B) {
						for i := 0; i < b.N; i++ {
							h.DistinctValuesCount()
						}
					})
					b.Run("Filter", func(b *testing.B) {
						for i := 0; i < b.N; i++ {
							h.Filter(ctx, c)
						}
					})
				})
			}
		})
	}
}
