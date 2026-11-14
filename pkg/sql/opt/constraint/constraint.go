// Copyright 2018 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package constraint

import (
	"context"
	"strings"

	"github.com/cockroachdb/cockroach/pkg/sql/opt"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/partition"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/errors"
)

const CancelCheckInterval = 16

// Constraint specifies the possible set of values that one or more columns
// will have in the result set. If this is a single column constraint, then
// that column's value will always be part of one of the spans in this
// constraint. If this is a multi-column constraint, then the combination of
// column values will always be part of one of the spans.
//
// Constrained columns are specified as an ordered list, and span key values
// correspond to those columns by position. Constraints are inferred from
// scalar filter conditions, since these restrict the set of possible results.
// Constraints over different combinations of columns can be combined together
// in a constraint set, which is a conjunction of constraints. See the
// Set struct comment for more details.
//
// A few examples:
//   - a constraint on @1 > 1: a single span             /@1: (/1 - ]
//   - a constraint on @1 = 1 AND @2 >= 1: a single span /@1/@2: [/1/1 - /1]
//   - a constraint on @1 < 5 OR @1 > 10: multiple spans /@1: [ - /5) (10 - ]
type Constraint struct {
	Columns Columns

	// Spans contains the spans in this constraint. The spans are always ordered
	// and non-overlapping.
	Spans Spans
}

// Init initializes the constraint to the columns in the key context and with
// the given spans.
func (c *Constraint) Init(keyCtx *KeyContext, spans *Spans) {
	for i := 1; i < spans.Count(); i++ {
		if !spans.Get(i).StartsStrictlyAfter(keyCtx, spans.Get(i-1)) {
			panic(errors.AssertionFailedf("spans must be ordered and non-overlapping"))
		}
	}
	// This initialization pattern ensures that fields are not unwittingly
	// reused. Field reuse must be explicit.
	*c = Constraint{
		Columns: keyCtx.Columns,
		Spans:   *spans,
	}
	c.Spans.makeImmutable()
}

// InitSingleSpan initializes the constraint to the columns in the key context
// and with one span.
func (c *Constraint) InitSingleSpan(keyCtx *KeyContext, span *Span) {
	// This initialization pattern ensures that fields are not unwittingly
	// reused. Field reuse must be explicit.
	*c = Constraint{
		Columns: keyCtx.Columns,
	}
	c.Spans.InitSingleSpan(span)
}

// IsContradiction returns true if there are no spans in the constraint.
func (c *Constraint) IsContradiction() bool {
	return c.Spans.Count() == 0
}

// IsUnconstrained returns true if the constraint contains an unconstrained
// span.
func (c *Constraint) IsUnconstrained() bool {
	return c.Spans.Count() == 1 && c.Spans.Get(0).IsUnconstrained()
}

// UnionWith merges the spans of the given constraint into this constraint.  The
// columns of both constraints must be the same. Constrained columns in the
// merged constraint can have values that are part of either of the input
// constraints.
func (c *Constraint) UnionWith(ctx context.Context, evalCtx *eval.Context, other *Constraint) {
	if !c.Columns.Equals(&other.Columns) {
		panic(errors.AssertionFailedf("column mismatch"))
	}
	if c.IsUnconstrained() || other.IsContradiction() {
		return
	}

	// Use variation on merge sort, because both sets of spans are ordered and
	// non-overlapping.

	left := &c.Spans
	leftIndex := 0
	right := &other.Spans
	rightIndex := 0
	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
	var result Spans
	result.Alloc(left.Count() + right.Count())

	for leftIndex < left.Count() || rightIndex < right.Count() {
		if rightIndex < right.Count() {
			if leftIndex >= left.Count() ||
				left.Get(leftIndex).Compare(&keyCtx, right.Get(rightIndex)) > 0 {
				// Swap the two sets, so that going forward the current left
				// span starts before the current right span.
				left, right = right, left
				leftIndex, rightIndex = rightIndex, leftIndex
			}
		}

		// Merge this span with any overlapping spans in left or right. Initially,
		// it can only overlap with spans in right, but after the merge we can
		// have new overlaps; hence why this is a loop and we check against both
		// left and right. For example:
		//   left : [/1 - /10] [/20 - /30] [/40 - /50]
		//   right: [/5 - /25] [/30 - /40]
		//                             span
		//   initial:                [/1 - /10]
		//   merge with [/5 - /25]:  [/1 - /25]
		//   merge with [/20 - /30]: [/1 - /30]
		//   merge with [/30 - /40]: [/1 - /40]
		//   merge with [/40 - /50]: [/1 - /50]
		//
		mergeSpan := *left.Get(leftIndex)
		leftIndex++
		for {
			// Note that Span.TryUnionWith returns false for a different reason
			// than Constraint.tryUnionWith. Span.TryUnionWith returns false
			// when the spans are not contiguous, and therefore the union cannot
			// be represented as a valid Span. Constraint.tryUnionWith returns
			// false when the merged spans are unconstrained (cover entire key
			// range), and therefore the union cannot be represented as a valid
			// Constraint.
			var ok bool
			if leftIndex < left.Count() {
				if mergeSpan.TryUnionWith(&keyCtx, left.Get(leftIndex)) {
					leftIndex++
					ok = true
				}
			}
			if rightIndex < right.Count() {
				if mergeSpan.TryUnionWith(&keyCtx, right.Get(rightIndex)) {
					rightIndex++
					ok = true
				}
			}

			// If neither union succeeded, then it means either:
			//   1. The spans don't merge into a single contiguous span, and will
			//      need to be represented separately in this constraint.
			//   2. There are no more spans to merge.
			if !ok {
				break
			}
		}
		result.Append(&mergeSpan)
	}

	c.Spans = result
	c.Spans.makeImmutable()
}

// IntersectWith intersects the spans of this constraint with those in the
// given constraint and updates this constraint with any overlapping spans. The
// columns of both constraints must be the same. If there are no overlapping
// spans, then the intersection is empty, and tryIntersectWith returns false.
// If a constraint set has even one empty constraint, then the entire set
// should be marked as empty and all constraints removed.
func (c *Constraint) IntersectWith(ctx context.Context, evalCtx *eval.Context, other *Constraint) {
	if !c.Columns.Equals(&other.Columns) {
		panic(errors.AssertionFailedf("column mismatch"))
	}
	if c.IsContradiction() || other.IsUnconstrained() {
		return
	}

	// Use variation on merge sort, because both sets of spans are ordered and
	// non-overlapping.

	left := &c.Spans
	leftIndex := 0
	right := &other.Spans
	rightIndex := 0
	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
	var result Spans
	result.Alloc(left.Count())

	for leftIndex < left.Count() && rightIndex < right.Count() {
		if left.Get(leftIndex).StartsAfter(&keyCtx, right.Get(rightIndex)) {
			rightIndex++
			continue
		}

		mergeSpan := *left.Get(leftIndex)
		if !mergeSpan.TryIntersectWith(&keyCtx, right.Get(rightIndex)) {
			leftIndex++
			continue
		}
		result.Append(&mergeSpan)

		// Skip past whichever span ends first, or skip past both if they have
		// the same endpoint.
		cmp := left.Get(leftIndex).CompareEnds(&keyCtx, right.Get(rightIndex))
		if cmp <= 0 {
			leftIndex++
		}
		if cmp >= 0 {
			rightIndex++
		}
	}

	c.Spans = result
	c.Spans.makeImmutable()
}

func (c Constraint) String() string {
	var b strings.Builder
	b.WriteString(c.Columns.String())
	b.WriteString(": ")
	if c.IsUnconstrained() {
		b.WriteString("unconstrained")
	} else if c.IsContradiction() {
		b.WriteString("contradiction")
	} else {
		b.WriteString(c.Spans.String())
	}
	return b.String()
}

// Contains returns true if the constraint contains every span in the given
// constraint.
func (c *Constraint) Contains(ctx context.Context, evalCtx *eval.Context, other *Constraint) bool {
	// The columns of the constraint must have a common prefix with the columns
	// from other constraint.
	prefixLength := c.Columns.PrefixLength(&other.Columns)
	if prefixLength == 0 {
		return false
	}

	// Only one of the constraints can have spans longer than the common prefix
	// length.
	if c.maxSpanKeyLength() > prefixLength && other.maxSpanKeyLength() > prefixLength {
		return false
	}

	// An unconstrained constraint contains all constraints.
	if c.IsUnconstrained() {
		return true
	}

	// A contradiction is contained by all constraints.
	if other.IsContradiction() {
		return true
	}

	// Use variation on merge sort, because both sets of spans are ordered and
	// non-overlapping.
	left := &c.Spans
	leftIndex := 0
	right := &other.Spans
	rightIndex := 0
	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)

	for leftIndex < left.Count() && rightIndex < right.Count() {
		// If the current left span starts after the current right span, then
		// the left span cannot contain the right span. Furthermore, no left
		// spans can contain the current right spans.
		cmpStart := left.Get(leftIndex).CompareStarts(&keyCtx, right.Get(rightIndex))
		if cmpStart > 0 {
			return false
		}

		cmpEnd := left.Get(leftIndex).CompareEnds(&keyCtx, right.Get(rightIndex))

		// If the current left span end has the same end as the current right
		// span, then the left span contains the right span. Move on to the next
		// left and right spans.
		if cmpEnd == 0 {
			leftIndex++
			rightIndex++
		}

		// If the current left span ends after the current right span, then
		// the left span contains the right span. The current left span could
		// also contain other right spans, so only increment rightIndex.
		if cmpEnd > 0 {
			rightIndex++
		}

		// If the current left span ends before the current right span, then the
		// left span cannot contain the right span, but other left spans could.
		// Move on to the next left span.
		if cmpEnd < 0 {
			leftIndex++
		}
	}

	// Return true if containment was proven for each span in right.
	return rightIndex == right.Count()
}

func (c *Constraint) maxSpanKeyLength() int {
	var maxLength int
	for i := 0; i < c.Spans.Count(); i++ {
		startLength, endLength := c.Spans.Get(i).StartKey().Length(), c.Spans.Get(i).EndKey().Length()
		if startLength > maxLength {
			maxLength = startLength
		}
		if endLength > maxLength {
			maxLength = endLength
		}
	}
	return maxLength
}

// ContainsSpan returns true if the constraint contains the given span (or a
// span that contains it).
func (c *Constraint) ContainsSpan(ctx context.Context, evalCtx *eval.Context, sp *Span) bool {
	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
	if cSpan, ok := c.findIntersectingSpan(&keyCtx, sp); ok {
		// The spans must overlap. Check if sp is fully contained.
		return sp.CompareStarts(&keyCtx, cSpan) >= 0 &&
			sp.CompareEnds(&keyCtx, cSpan) <= 0
	}
	return false
}

// IntersectsSpan returns true if the constraint overlaps the given span.
func (c *Constraint) IntersectsSpan(ctx context.Context, evalCtx *eval.Context, sp *Span) bool {
	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
	_, ok := c.findIntersectingSpan(&keyCtx, sp)
	return ok
}

// findIntersectingSpan performs binary search to find a span within
// the constraint that overlaps sp.
func (c *Constraint) findIntersectingSpan(keyCtx *KeyContext, sp *Span) (_ *Span, ok bool) {
	for l, r := 0, c.Spans.Count()-1; l <= r; {
		m := (l + r) / 2
		cSpan := c.Spans.Get(m)
		if sp.StartsAfter(keyCtx, cSpan) {
			l = m + 1
		} else if cSpan.StartsAfter(keyCtx, sp) {
			r = m - 1
		} else {
			// The spans must overlap.
			return cSpan, true
		}
	}
	return nil, false
}

// Combine refines the receiver constraint using constraints on a suffix of the
// same list of columns. For example:
//
//	c:      /a/b: [/1 - /2] [/4 - /4]
//	other:  /b: [/5 - /5]
//	result: /a/b: [/1/5 - /2/5] [/4/5 - /4/5]
func (c *Constraint) Combine(
	ctx context.Context, evalCtx *eval.Context, other *Constraint, checkCancellation func(),
) {
	if !other.Columns.IsStrictSuffixOf(&c.Columns) {
		// Note: we don't want to let the c and other pointers escape by passing
		// them directly to Sprintf.
		panic(errors.AssertionFailedf("%s not a suffix of %s", other.String(), c.String()))
	}
	if c.IsUnconstrained() || c.IsContradiction() || other.IsUnconstrained() {
		return
	}
	if other.IsContradiction() {
		c.Spans = Spans{}
		c.Spans.makeImmutable()
		return
	}
	offset := c.Columns.Count() - other.Columns.Count()

	var result Spans
	// We only initialize result if we determine that we need to modify the list
	// of spans.
	var resultInitialized bool
	keyCtx := KeyContext{Columns: c.Columns, Ctx: ctx, EvalCtx: evalCtx}

	numIterations := 0
	cancelCheck := func() {
		numIterations++
		if checkCancellation != nil && (numIterations%CancelCheckInterval) == 0 {
			checkCancellation()
		}
	}
	for i := 0; i < c.Spans.Count(); i++ {
		cancelCheck()
		sp := *c.Spans.Get(i)

		startLen, endLen := sp.start.Length(), sp.end.Length()

		// Try to extend the start and end keys.
		// TODO(radu): we could look at offsets in between 0 and startLen/endLen and
		// potentially tighten up the spans (e.g. (a, b) > (1, 2) AND b > 10).

		if startLen == endLen && startLen == offset &&
			sp.start.Compare(&keyCtx, sp.end, ExtendLow, ExtendLow) == 0 {
			// Special case when the start and end keys are equal (i.e. an exact value
			// on this column). This is the only case where we can break up a single
			// span into multiple spans. Note that this implies inclusive boundaries.
			//
			// For example:
			//  @1 = 1 AND @2 IN (3, 4, 5)
			//  constraint[0]:
			//    [/1 - /1]
			//  constraint[1]:
			//    [/3 - /3]
			//    [/4 - /4]
			//    [/5 - /5]
			//  We break up the span to get:
			//    [/1/3 - /1/3]
			//    [/1/4 - /1/4]
			//    [/1/5 - /1/5]

			if !resultInitialized {
				resultInitialized = true
				result.Alloc(c.Spans.Count() + other.Spans.Count())
				for j := 0; j < i; j++ {
					result.Append(c.Spans.Get(j))
				}
			}
			for j := 0; j < other.Spans.Count(); j++ {
				cancelCheck()
				extSp := other.Spans.Get(j)
				var newSp Span
				newSp.Init(
					sp.start.Concat(extSp.start), extSp.startBoundary,
					sp.end.Concat(extSp.end), extSp.endBoundary,
				)
				result.Append(&newSp)
			}
			continue
		}

		var modified bool
		if startLen == offset && sp.startBoundary == IncludeBoundary {
			// We can advance the starting boundary. Calculate constraints for the
			// column that follows. If we have multiple constraints, we can only use
			// the start of the first one to tighten the span.
			// For example:
			//   @1 >= 2 AND @2 IN (1, 2, 3).
			//   constraints[0]:
			//     [/2 - ]
			//   constraints[1]:
			//     [/1 - /1]
			//     [/2 - /2]
			//     [/3 - /3]
			//   The best we can do is tighten the span to:
			//     [/2/1 - ]
			extSp := other.Spans.Get(0)
			if extSp.start.Length() > 0 {
				sp.start = sp.start.Concat(extSp.start)
				sp.startBoundary = extSp.startBoundary
				modified = true
			}
		}
		// End key case is symmetric with the one above.
		if endLen == offset && sp.endBoundary == IncludeBoundary {
			extSp := other.Spans.Get(other.Spans.Count() - 1)
			if extSp.end.Length() > 0 {
				sp.end = sp.end.Concat(extSp.end)
				sp.endBoundary = extSp.endBoundary
				modified = true
			}
		}
		if modified {
			// We only initialize result if we need to modify the list of spans.
			if !resultInitialized {
				resultInitialized = true
				result.Alloc(c.Spans.Count())
				for j := 0; j < i; j++ {
					cancelCheck()
					result.Append(c.Spans.Get(j))
				}
			}
			// The span can become invalid (empty). For example:
			//   /1/2: [/1 - /1/2]
			//   /2: [/5 - /5]
			// This results in an invalid span [/1/5 - /1/2] which we must discard.
			if sp.start.Compare(&keyCtx, sp.end, sp.startExt(), sp.endExt()) < 0 {
				result.Append(&sp)
			}
		} else {
			if resultInitialized {
				result.Append(&sp)
			}
		}
	}
	if resultInitialized {
		c.Spans = result
		c.Spans.makeImmutable()
	}
}

// ConsolidateSpans merges spans that have consecutive boundaries. For example:
//
//	[/1 - /2] [/3 - /4] becomes [/1 - /4].
//
// An optional PrefixSorter parameter describes the localities of partitions in
// the index for which the Constraint is being built. Spans belonging to 100%
// local partitions will not be consolidated with spans that overlap any remote
// row ranges. A local row range is one whose leaseholder region preference is
// the same region as the gateway region.
func (c *Constraint) ConsolidateSpans(
	ctx context.Context, evalCtx *eval.Context, ps partition.PrefixSorter,
) {
	keyCtx := KeyContext{Columns: c.Columns, Ctx: ctx, EvalCtx: evalCtx}
	var result Spans

	if c.Spans.Count() < 1 {
		return
	}
	indexHasLocalAndRemoteParts := !ps.Empty()
	spanIsLocal, lastSpanIsLocal, localRemoteCrossover := false, false, false

	// Initializations for the first span so we avoid putting a conditional in the
	// below 'for' loop
	if indexHasLocalAndRemoteParts {
		last := c.Spans.Get(0)
		if match, ok := FindMatch(last, ps); ok {
			if match.IsLocal {
				lastSpanIsLocal = true
			}
		}
	}

	for i := 1; i < c.Spans.Count(); i++ {
		last := c.Spans.Get(i - 1)
		sp := c.Spans.Get(i)
		if indexHasLocalAndRemoteParts {
			spanIsLocal = false
			if match, ok := FindMatch(sp, ps); ok {
				if match.IsLocal {
					spanIsLocal = true
				}
			}
			// If last span is in the local gateway region and the current span is
			// not, or vice versa, save this info so we don't combine these spans.
			localRemoteCrossover = spanIsLocal != lastSpanIsLocal
		}
		// Do not merge local spans with remote spans because a span must be 100%
		// local in order to utilize locality optimized search.
		// An example query on a LOCALITY REGIONAL BY ROW table which this
		// benefits is:
		// SELECT * FROM regional_by_row_table WHERE pk <> 4 LIMIT 3;
		if last.endBoundary == IncludeBoundary && sp.startBoundary == IncludeBoundary &&
			sp.start.IsNextKey(&keyCtx, last.end) && !localRemoteCrossover {
			// We only initialize `result` if we need to change something.
			if result.Count() == 0 {
				result.Alloc(c.Spans.Count() - 1)
				for j := 0; j < i; j++ {
					result.Append(c.Spans.Get(j))
				}
			}
			r := result.Get(result.Count() - 1)
			r.end = sp.end
			r.endBoundary = sp.endBoundary
		} else {
			if result.Count() != 0 {
				result.Append(sp)
			}
		}
		lastSpanIsLocal = spanIsLocal
	}
	if result.Count() != 0 {
		c.Spans = result
		c.Spans.makeImmutable()
	}
}

// ExactPrefix returns the length of the longest column prefix which are
// constrained to a single value. For example:
//
//	/a/b/c: [/1/2/3 - /1/2/3]                    ->  ExactPrefix = 3
//	/a/b/c: [/1/2/3 - /1/2/3] [/1/2/5 - /1/2/8]  ->  ExactPrefix = 2
//	/a/b/c: [/1/2/3 - /1/2/3] [/1/2/5 - /1/3/8]  ->  ExactPrefix = 1
//	/a/b/c: [/1/2/3 - /1/2/3] [/1/3/3 - /1/3/3]  ->  ExactPrefix = 1
//	/a/b/c: [/1/2/3 - /1/2/3] [/3 - /4]          ->  ExactPrefix = 0
func (c *Constraint) ExactPrefix(ctx context.Context, evalCtx *eval.Context) int {
	if c.IsContradiction() {
		return 0
	}

	for col := 0; ; col++ {
		// Check if all spans have the same value for this column.
		var val tree.Datum
		for i := 0; i < c.Spans.Count(); i++ {
			sp := c.Spans.Get(i)
			if sp.start.Length() <= col || sp.end.Length() <= col {
				return col
			}
			startVal := sp.start.Value(col)
			if cmp, err := startVal.Compare(ctx, evalCtx, sp.end.Value(col)); err != nil {
				panic(err)
			} else if cmp != 0 {
				return col
			}
			if i == 0 {
				val = startVal
			} else if cmp, err := startVal.Compare(ctx, evalCtx, val); err != nil {
				panic(err)
			} else if cmp != 0 {
				return col
			}
		}
	}
}

// ConstrainedColumns returns the number of columns which are constrained by
// the Constraint. For example:
//
//	/a/b/c: [/1/1 - /1] [/3 - /3]
//
// has 2 constrained columns. This may be less than the total number of columns
// in the constraint, especially if it represents an index constraint.
func (c *Constraint) ConstrainedColumns(evalCtx *eval.Context) int {
	count := 0
	for i := 0; i < c.Spans.Count(); i++ {
		sp := c.Spans.Get(i)
		start := sp.StartKey()
		end := sp.EndKey()
		if start.Length() > count {
			count = start.Length()
		}
		if end.Length() > count {
			count = end.Length()
		}
	}

	return count
}

// Prefix returns the length of the longest prefix of columns for which all the
// spans have the same start and end values. For example:
//
//	/a/b/c: [/1/1/1 - /1/1/2] [/3/3/3 - /3/3/4]
//
// has prefix 2.
//
// Note that Prefix returns a value that is greater than or equal to the value
// returned by ExactPrefix. For example:
//
//	/a/b/c: [/1/2/3 - /1/2/3] [/1/2/5 - /1/3/8] -> ExactPrefix = 1, Prefix = 1
//	/a/b/c: [/1/2/3 - /1/2/3] [/1/3/3 - /1/3/3] -> ExactPrefix = 1, Prefix = 3
func (c *Constraint) Prefix(ctx context.Context, evalCtx *eval.Context) int {
	if c.IsContradiction() {
		return 0
	}

	prefix := 0
	for ; prefix < c.Columns.Count(); prefix++ {
		for i := 0; i < c.Spans.Count(); i++ {
			sp := c.Spans.Get(i)
			start := sp.StartKey()
			end := sp.EndKey()
			if start.Length() <= prefix || end.Length() <= prefix {
				return prefix
			}
			if cmp, err := start.Value(prefix).Compare(ctx, evalCtx, end.Value(prefix)); err != nil {
				panic(err)
			} else if cmp != 0 {
				return prefix
			}
		}
	}

	return prefix
}

// ExtractConstCols returns a set of columns which are restricted to be
// constant by the constraint.
//
// For example, in this constraint, columns a and c are constant:
//
//	/a/b/c: [/1/1/1 - /1/1/1] [/1/4/1 - /1/4/1]
//
// However, none of the columns in this constraint are constant:
//
//	/a/b: [/1/1 - /2/1] [/3/1 - /3/1]
//
// Even though column b might appear to be constant, the first span allows
// column b to take on any value. For example, a=1 and b=100 is contained in
// the first span.
//
// This function returns all columns which have the same value for all spans,
// and are within the constraint prefix (see Constraint.Prefix() for details).
func (c *Constraint) ExtractConstCols(ctx context.Context, evalCtx *eval.Context) opt.ColSet {
	var res opt.ColSet
	prefix := c.Prefix(ctx, evalCtx)
	for col := 0; col < prefix; col++ {
		// Check if all spans have the same value for this column.
		var val tree.Datum
		allMatch := true
		for i := 0; i < c.Spans.Count(); i++ {
			sp := c.Spans.Get(i)
			// We only need to check the start value, since we know the end value is
			// the same as the start value for all columns within the prefix.
			startVal := sp.start.Value(col)
			if i == 0 {
				val = startVal
			} else if cmp, err := startVal.Compare(ctx, evalCtx, val); err != nil {
				panic(err)
			} else if cmp != 0 {
				allMatch = false
				break
			}
		}
		if allMatch {
			res.Add(c.Columns.Get(col).ID())
		}
	}

	return res
}

// SpansShareRangeFrom returns true if every span constrains the columns from
// the given offset onward identically: the spans' start keys agree from that
// offset onward, as do their end keys and their boundaries. For example, the
// spans of
//
//	/a/b: [/1/10 - /1] [/2/10 - /2]
//
// share a range from offset 1, since every span constrains b to [10, +inf)
// within its value of a. When the offset is the prefix (see Prefix), the
// column at that offset is a shared range column: unlike a constant column
// (see ExtractConstCols), which lies within the prefix, it can take on many
// values, but the same ones within every span.
//
// The constraint must have at least one span, and offset must be at most the
// prefix. Past the prefix, a column before the offset can vary within a span,
// so keys that agree from the offset onward need not describe a range of the
// column at the offset: the spans of /a/b/c: [/1/5/10 - /1/6/10]
// [/1/7/10 - /1/8/10] agree from offset 2, yet neither confines c to 10, since
// b varies within each.
func (c *Constraint) SpansShareRangeFrom(
	ctx context.Context, evalCtx *eval.Context, offset int,
) bool {
	first := c.Spans.Get(0)
	for i := 1; i < c.Spans.Count(); i++ {
		sp := c.Spans.Get(i)
		if sp.StartBoundary() != first.StartBoundary() || sp.EndBoundary() != first.EndBoundary() ||
			!keysEqualFrom(ctx, evalCtx, sp.StartKey(), first.StartKey(), offset) ||
			!keysEqualFrom(ctx, evalCtx, sp.EndKey(), first.EndKey(), offset) {
			return false
		}
	}
	return true
}

// keysEqualFrom returns true if the two keys have the same length and equal
// values at every position from offset onward.
func keysEqualFrom(ctx context.Context, evalCtx *eval.Context, a, b Key, offset int) bool {
	if a.Length() != b.Length() {
		return false
	}
	for i := offset; i < a.Length(); i++ {
		if cmp, err := a.Value(i).Compare(ctx, evalCtx, b.Value(i)); err != nil {
			panic(err)
		} else if cmp != 0 {
			return false
		}
	}
	return true
}

// ExtractNotNullCols finds the set of columns that cannot be NULL without
// violating the constraint, and adds them to the given column set.
func (c *Constraint) ExtractNotNullCols(
	ctx context.Context, evalCtx *eval.Context, cols *opt.ColSet,
) {
	if c.IsUnconstrained() || c.IsContradiction() {
		return
	}

	// If we have a span where the start and end key value diverge for a column,
	// none of the columns that follow can be not-null. For example:
	//   /1/2/3: [/1/2/3 - /1/4/1]
	// Because the span is not restricted to a single value on column 2, column 3
	// can take any value, like /1/3/NULL.
	//
	// Find the longest prefix of columns for which all the spans have the same
	// start and end values. For example:
	//   [/1/1/1 - /1/1/2] [/3/3/3 - /3/3/4]
	// has prefix 2. Only these columns and the first following column can be
	// known to be not-null.
	prefix := c.Prefix(ctx, evalCtx)
	for i := 0; i < prefix; i++ {
		// hasNull identifies cases like [/1/NULL/1 - /1/NULL/2].
		hasNull := false
		for j := 0; j < c.Spans.Count(); j++ {
			start := c.Spans.Get(j).StartKey()
			hasNull = hasNull || start.Value(i) == tree.DNull
		}
		if !hasNull {
			cols.Add(c.Columns.Get(i).ID())
		}
	}
	if prefix == c.Columns.Count() {
		return
	}

	// Now look at the first column that follows the prefix.
	col := c.Columns.Get(prefix)
	for i := 0; i < c.Spans.Count(); i++ {
		span := c.Spans.Get(i)
		var key Key
		var boundary SpanBoundary
		if !col.Descending() {
			key, boundary = span.StartKey(), span.StartBoundary()
		} else {
			key, boundary = span.EndKey(), span.EndBoundary()
		}
		// If the span is unbounded on the NULL side, or if it is of the form
		// [/NULL - /x], the column is nullable.
		if key.Length() <= prefix || (key.Value(prefix) == tree.DNull && boundary == IncludeBoundary) {
			return
		}
	}
	// All spans constrain col to be not-null.
	cols.Add(col.ID())
}

// CalculateMaxResults returns an integer indicating the maximum number of
// results that can be read from indexCols by using c.Spans. The indexCols
// are assumed to form at least a weak key.
// If ok is false, the maximum number of results could not be deduced.
// We can calculate the maximum number of results when both of the following
// are satisfied:
//  1. The index columns form a weak key (assumption), and the spans do not
//     specify any nulls.
//  2. All spans cover all the columns of the index and have equal start and
//     end keys up to but not necessarily including the last column.
//
// TODO(asubiotto): The only reason to extract this is that both the heuristic
// planner and optimizer need this logic, due to the heuristic planner planning
// mutations. Once the optimizer plans mutations, this method can go away.
func (c *Constraint) CalculateMaxResults(
	ctx context.Context, evalCtx *eval.Context, indexCols opt.ColSet, notNullCols opt.ColSet,
) (_ uint64, ok bool) {
	// Ensure that if we have nullable columns, we are only reading non-null
	// values, given that a unique index allows an arbitrary number of duplicate
	// entries if they have NULLs.
	notNullCols = notNullCols.Copy()
	c.ExtractNotNullCols(ctx, evalCtx, &notNullCols)
	if !indexCols.SubsetOf(notNullCols) {
		return 0, false
	}

	numCols := c.Columns.Count()

	// Check if the longest prefix of columns for which all the spans have the
	// same start and end values covers all columns.
	prefix := c.Prefix(ctx, evalCtx)
	var distinctVals uint64
	if prefix < numCols-1 {
		return 0, false
	}
	if prefix == numCols-1 {
		keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
		// If the prefix does not include the last column, calculate the number of
		// distinct values possible in the span.
		for i := 0; i < c.Spans.Count(); i++ {
			sp := c.Spans.Get(i)
			spanDistinctVals, ok := sp.KeyCount(&keyCtx, numCols)
			if !ok {
				return 0, false
			}
			distinctVals += uint64(spanDistinctVals)
		}
	} else {
		distinctVals = uint64(c.Spans.Count())
	}
	return distinctVals, true
}

// CollectFirstColumnValues examines the Span first-column prefix ranges in c
// and returns all included values. If a null value is included, hasNullValue
// is returned as true.
func (c *Constraint) CollectFirstColumnValues(
	ctx context.Context, evalCtx *eval.Context,
) (_ tree.Datums, hasNullValue bool, ok bool) {
	if c.IsContradiction() || c.IsUnconstrained() {
		return nil, false, false
	}
	numSpans := c.Spans.Count()
	values := make(tree.Datums, 0, numSpans)

	keyCtx := MakeKeyContext(ctx, &c.Columns, evalCtx)
	hasNullValue = false
	var prevValue tree.Datum
	addValueIfNotDup := func(value tree.Datum) {
		if prevValue == nil || keyCtx.Compare(0, prevValue, value) != 0 {
			values = append(values, value)
			prevValue = value
		}
	}

	// Traverse all the spans and collect all of the unique span prefixes of
	// length 1.
	for k := 0; k < numSpans; k++ {
		span := c.Spans.Get(k)

		startKey := c.Spans.Get(k).StartKey()
		keyCount, ok := span.KeyCount(&keyCtx, 1)

		if !ok {
			return nil, false, false
		}
		currKey := startKey.CutBack(startKey.Length() - 1)
		for l, ok := 0, true; l < int(keyCount); l++ {
			if !ok {
				return nil, false, false
			}
			if currKey.IsEmpty() {
				return nil, false, false
			}
			if currKey.Value(0) == tree.DNull {
				hasNullValue = true
			}
			addValueIfNotDup(currKey.Value(0))
			currKey, ok = currKey.Next(&keyCtx)
		}
	}
	if len(values) < 1 {
		return nil, false, false
	}
	return values, hasNullValue, true
}
