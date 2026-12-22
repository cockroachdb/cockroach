// Copyright 2017 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package idxconstraint

import (
	"context"
	"regexp"
	"strings"

	"github.com/cockroachdb/cockroach/pkg/sql/opt"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/cat"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/constraint"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/memo"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/norm"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/partition"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/util"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/ltree"
	"github.com/cockroachdb/errors"
)

// Convenience aliases to avoid the constraint prefix everywhere.
const includeBoundary = constraint.IncludeBoundary
const excludeBoundary = constraint.ExcludeBoundary

var emptyKey = constraint.EmptyKey
var emptySpans = constraint.Spans{}

func (c *indexConstraintCtx) contradiction(offset int, out *constraint.Constraint) {
	out.Init(&c.keyCtx[offset], &emptySpans)
}

func (c *indexConstraintCtx) unconstrained(offset int, out *constraint.Constraint) {
	out.InitSingleSpan(&c.keyCtx[offset], &constraint.UnconstrainedSpan)
}

// singleSpan creates a constraint with a single span.
//
// If swap is true, the start and end key/boundary are swapped (this is provided
// just for convenience, to avoid having two branches in every caller).
func (c *indexConstraintCtx) singleSpan(
	offset int,
	start constraint.Key,
	startBoundary constraint.SpanBoundary,
	end constraint.Key,
	endBoundary constraint.SpanBoundary,
	swap bool,
	out *constraint.Constraint,
) {
	var span constraint.Span
	if !swap {
		span.Init(start, startBoundary, end, endBoundary)
	} else {
		span.Init(end, endBoundary, start, startBoundary)
	}
	keyCtx := &c.keyCtx[offset]
	span.PreferInclusive(keyCtx)
	out.InitSingleSpan(keyCtx, &span)
}

// eqSpan returns a span that constrains a column to a single value (which
// can be DNull).
func (c *indexConstraintCtx) eqSpan(offset int, value tree.Datum, out *constraint.Constraint) {
	var span constraint.Span
	key := constraint.MakeKey(value)
	span.Init(key, includeBoundary, key, includeBoundary)
	out.InitSingleSpan(&c.keyCtx[offset], &span)
}

func (c *indexConstraintCtx) notNullStartKey(offset int) (constraint.Key, constraint.SpanBoundary) {
	if !c.isNullable(offset) {
		return emptyKey, includeBoundary
	}
	return constraint.MakeKey(tree.DNull), excludeBoundary
}

// makeNotNullSpan returns a span that constrains the column to non-NULL values.
// If the column is not nullable, returns a full span.
func (c *indexConstraintCtx) makeNotNullSpan(offset int, out *constraint.Constraint) {
	if !c.isNullable(offset) {
		// The column is not nullable; not-null constraints aren't useful.
		c.unconstrained(offset, out)
		return
	}
	c.singleSpan(
		offset,
		constraint.MakeKey(tree.DNull), excludeBoundary,
		emptyKey, includeBoundary,
		c.columns[offset].Descending(),
		out,
	)
}

// makeStringPrefixSpan returns a span that constrains string column <offset>
// to strings having the given prefix.
func (c *indexConstraintCtx) makeStringPrefixSpan(
	offset int, prefix string, out *constraint.Constraint,
) {
	startKey, startBoundary := constraint.MakeKey(tree.NewDString(prefix)), includeBoundary
	endKey, endBoundary := emptyKey, includeBoundary

	i := len(prefix) - 1
	for ; i >= 0 && prefix[i] == 0xFF; i-- {
	}

	// If i < 0, we have a prefix like "\xff\xff\xff"; there is no ending value.
	if i >= 0 {
		// A few examples:
		//   prefix      -> endValue
		//   ABC         -> ABD
		//   ABC\xff     -> ABD
		//   ABC\xff\xff -> ABD
		endVal := []byte(prefix[:i+1])
		endVal[i]++
		endDatum := tree.NewDString(string(endVal))
		endKey = constraint.MakeKey(endDatum)
		endBoundary = excludeBoundary
	}
	c.singleSpan(
		offset,
		startKey, startBoundary, endKey, endBoundary,
		c.columns[offset].Descending(),
		out,
	)
}

// verifyType checks that the type of the index column <offset> matches the
// given type. We disallow mixed-type comparisons because it would result in
// incorrect encodings (#4313).
func (c *indexConstraintCtx) verifyType(offset int, typ *types.T) bool {
	return typ.Family() == types.UnknownFamily || c.colType(offset).Equivalent(typ)
}

// makeSpansForSingleColumn creates spans for a single index column from a
// simple comparison expression. The arguments are the operator and right
// operand. The <tight> return value indicates if the spans are exactly
// equivalent to the expression (and not weaker).
func (c *indexConstraintCtx) makeSpansForSingleColumn(
	offset int, op opt.Operator, val opt.Expr, out *constraint.Constraint,
) (tight bool) {
	if op == opt.InOp && memo.CanExtractConstTuple(val) {
		tupVal := val.(*memo.TupleExpr)
		// If the IN list has more elements than the span limit, return
		// unconstrained.
		if c.spanLimit > 0 && len(tupVal.Elems) > c.spanLimit {
			log.VEventf(c.ctx, 2,
				"not building spans for IN list: has %d elements, exceeds optimizer_span_limit of %d",
				len(tupVal.Elems), c.spanLimit,
			)
			c.unconstrained(offset, out)
			return false
		}
		keyCtx := &c.keyCtx[offset]
		var spans constraint.Spans
		spans.Alloc(len(tupVal.Elems))
		for _, child := range tupVal.Elems {
			datum := memo.ExtractConstDatum(child)
			if !c.verifyType(offset, datum.ResolvedType()) {
				c.unconstrained(offset, out)
				return false
			}
			if datum == tree.DNull {
				// Ignore NULLs - they can't match any values
				continue
			}
			var sp constraint.Span
			sp.Init(
				constraint.MakeKey(datum), includeBoundary,
				constraint.MakeKey(datum), includeBoundary,
			)
			spans.Append(&sp)
		}
		if c.columns[offset].Descending() {
			// Reverse the order of the spans.
			for i, j := 0, spans.Count()-1; i < j; i, j = i+1, j-1 {
				si, sj := spans.Get(i), spans.Get(j)
				*si, *sj = *sj, *si
			}
		}
		spans.SortAndMerge(keyCtx)
		out.Init(keyCtx, &spans)
		return true
	}

	if opt.IsConstValueOp(val) {
		return c.makeSpansForSingleColumnDatum(offset, op, memo.ExtractConstDatum(val), out)
	}

	c.unconstrained(offset, out)
	return false
}

// makeSpansForSingleColumnDatum creates spans for a single index column from a
// simple comparison expression with a constant value on the right-hand side.
func (c *indexConstraintCtx) makeSpansForSingleColumnDatum(
	offset int, op opt.Operator, datum tree.Datum, out *constraint.Constraint,
) (tight bool) {
	if !c.verifyType(offset, datum.ResolvedType()) {
		c.unconstrained(offset, out)
		return false
	}
	if datum == tree.DNull {
		switch op {
		case opt.EqOp, opt.LtOp, opt.GtOp, opt.LeOp, opt.GeOp, opt.NeOp:
			// The result of this expression is always NULL. Normally, this expression
			// should have been converted to NULL during type checking; but if the
			// NULL is coming from a placeholder, that doesn't happen.
			c.contradiction(offset, out)
			return true

		case opt.IsOp:
			if !c.isNullable(offset) {
				// The column is not nullable; IS NULL is always false.
				c.contradiction(offset, out)
				return true
			}
			c.eqSpan(offset, tree.DNull, out)
			return true

		case opt.IsNotOp:
			c.makeNotNullSpan(offset, out)
			return true
		}
		c.unconstrained(offset, out)
		return false
	}

	switch op {
	case opt.EqOp, opt.IsOp:
		c.eqSpan(offset, datum, out)
		return true

	case opt.LtOp, opt.GtOp, opt.LeOp, opt.GeOp:
		startKey, startBoundary := c.notNullStartKey(offset)
		endKey, endBoundary := emptyKey, includeBoundary
		k := constraint.MakeKey(datum)
		switch op {
		case opt.LtOp:
			endKey, endBoundary = k, excludeBoundary
		case opt.LeOp:
			endKey, endBoundary = k, includeBoundary
		case opt.GtOp:
			startKey, startBoundary = k, excludeBoundary
		case opt.GeOp:
			startKey, startBoundary = k, includeBoundary
		}

		c.singleSpan(
			offset, startKey, startBoundary, endKey, endBoundary,
			c.columns[offset].Descending(),
			out,
		)
		return true

	case opt.NeOp, opt.IsNotOp:
		// Build constraint that doesn't contain the key:
		//   if nullable or IsNotOp   : [ - key) (key - ]
		//   if not nullable and NeOp : (/NULL - key) (key - ]
		//
		// If the key is the minimum possible value for the column type, the span
		// (/NULL - key) will never contain any values and can be omitted. The span
		// [ - key) is similar if the column is not nullable.
		//
		// Similarly, if the key is the maximum possible value, the span (key - ]
		// can be omitted.
		startKey, startBoundary := emptyKey, includeBoundary
		if op == opt.NeOp {
			startKey, startBoundary = c.notNullStartKey(offset)
		}
		key := constraint.MakeKey(datum)
		descending := c.columns[offset].Descending()
		if !(startKey.IsEmpty() && c.isNullable(offset)) && datum.IsMin(c.ctx, c.evalCtx) {
			// Omit the (/NULL - key) span by setting a contradiction, so that the
			// UnionWith call below will result in just the second span.
			c.contradiction(offset, out)
		} else {
			c.singleSpan(offset, startKey, startBoundary, key, excludeBoundary, descending, out)
		}
		if !datum.IsMax(c.ctx, c.evalCtx) {
			var other constraint.Constraint
			c.singleSpan(offset, key, excludeBoundary, emptyKey, includeBoundary, descending, &other)
			out.UnionWith(c.ctx, c.evalCtx, &other)
		}
		return true

	case opt.LikeOp:
		if s, ok := tree.AsDString(datum); ok {
			// Normalize the like pattern to a regexp.
			if pattern, err := eval.LikeEscape(string(s)); err == nil {
				if re, err := regexp.Compile(pattern); err == nil {
					prefix, complete := re.LiteralPrefix()
					if complete {
						c.eqSpan(offset, tree.NewDString(prefix), out)
						return true
					}
					if prefix == "" {
						// Mask starts with _ or %.
						c.unconstrained(offset, out)
						return false
					}
					c.makeStringPrefixSpan(offset, prefix, out)
					// If pattern is simply prefix + .* the span is tight. Also pattern
					// will have regexp special chars escaped and so prefix needs to be
					// escaped too.
					prefixEscape := regexp.QuoteMeta(prefix)
					return strings.HasSuffix(pattern, ".*") && strings.TrimSuffix(pattern, ".*") == prefixEscape
				}
			}
		}

	case opt.SimilarToOp:
		// a SIMILAR TO 'foo_*' -> prefix "foo"
		if s, ok := tree.AsDString(datum); ok {
			pattern := eval.SimilarEscape(string(s))
			if re, err := regexp.Compile(pattern); err == nil {
				prefix, complete := re.LiteralPrefix()
				if complete {
					c.eqSpan(offset, tree.NewDString(prefix), out)
					return true
				}
				c.makeStringPrefixSpan(offset, prefix, out)
				return false
			}
		}

	case opt.RegMatchOp:
		// As opposed to LIKE or SIMILAR TO, the match can be a substring (unless we
		// specifically anchor with ^ and $). For example, (x ~ 'foo') is true for
		// x='abcfooxyz'. We can only constrain an index if the regexp is anchored
		// at the beginning, e.g. (x ~ '^foo'). So we check for ^ at the beginning
		// of the pattern.
		if pattern, ok := tree.AsDString(datum); ok && len(pattern) > 0 &&
			pattern[0] == '^' {
			if re, err := regexp.Compile(string(pattern[1:])); err == nil {
				prefix, complete := re.LiteralPrefix()
				// If complete is true, we have a case like (x ~ `^foo`) which is true
				// iff the prefix of the string is `foo`; so the span is tight.
				//
				// Note that <complete> is not true for `^foo$` (which is good - the
				// span would not be tight in that case; we would need an eqSpan). We
				// can't easily detect this case by just checking if the last character
				// is $ - it could be part of an escape.
				c.makeStringPrefixSpan(offset, prefix, out)
				return complete
			}
		}

	case opt.ContainsOp:
		if l, ok := datum.(*tree.DLTree); ok {
			var spans constraint.Spans
			// We need to create an equality span for each subtree of the LTree that
			// is rooted from the root, including the empty ltree.
			spans.Alloc(l.LTree.Len() + 1)
			keyCtx := &c.keyCtx[offset]
			for i := 0; i <= l.LTree.Len(); i++ {
				var subLTree ltree.T
				if l.LTree.Compare(ltree.Empty) != 0 {
					var err error
					subLTree, err = l.LTree.SubPath(0 /* offset */, i /* length */)
					if err != nil {
						panic(err)
					}
				} else {
					// SubPath is not graceful with empty ltree, thus we handle it here.
					subLTree = ltree.Empty
				}
				key := constraint.MakeKey(tree.NewDLTree(subLTree))
				var sp constraint.Span
				sp.Init(key, includeBoundary, key, includeBoundary)
				spans.Append(&sp)
			}
			// Given how we've constructed the spans, they already are ordered and
			// unique, but we choose to call SortAndMerge for symmetry with other
			// expressions and as a sanity check (the function exits quickly if the
			// ordering is already correct).
			spans.SortAndMerge(keyCtx)
			out.Init(keyCtx, &spans)
			return true
		}

	case opt.ContainedByOp:
		if l, ok := datum.(*tree.DLTree); ok {
			end, ok := l.LTree.NextSibling()
			if !ok {
				// An empty LTree represents the root of the tree, so it
				// includes all non-NULL LTrees.
				// TODO(mgartner): This could be constrained by excluding NULLs.
				break
			}
			startKey := constraint.MakeKey(l)
			endKey := constraint.MakeKey(tree.NewDLTree(end))
			c.singleSpan(
				offset, startKey, includeBoundary, endKey, excludeBoundary,
				c.columns[offset].Descending(),
				out,
			)
			return true
		}
	}
	c.unconstrained(offset, out)
	return false
}

// makeSpansForTupleInequality creates spans for index columns starting at
// <offset> from a tuple inequality.
// Assumes that ev.Operator() is an inequality and both sides are tuples.
// The <tight> return value indicates if the spans are exactly equivalent
// to the expression (and not weaker).
func (c *indexConstraintCtx) makeSpansForTupleInequality(
	offset int, e opt.Expr, out *constraint.Constraint,
) (tight bool) {
	lhs, rhs := e.Child(0).(*memo.TupleExpr), e.Child(1).(*memo.TupleExpr)

	// Find the longest prefix of the tuple that maps to index columns (with the
	// same direction) starting at <offset>.
	prefixLen := 0
	descending := c.columns[offset].Descending()
	nullVal := false
	for i, leftChild := range lhs.Elems {
		rightChild := rhs.Elems[i]
		if !(offset+i < len(c.columns) && c.isIndexColumn(leftChild, offset+i)) {
			// Variable doesn't refer to the column of interest.
			break
		}
		if !opt.IsConstValueOp(rightChild) {
			// Right-hand value is not a constant.
			break
		}
		if !c.verifyType(offset+i, rightChild.DataType()) {
			// We have a mixed-type comparison; we can't encode this in a span
			// (see #4313).
			break
		}
		if rightChild.Op() == opt.NullOp {
			// NULLs are tricky and require special handling; see
			// nullVal related code below.
			nullVal = true
			break
		}
		if c.columns[offset+i].Descending() != descending && e.Op() != opt.NeOp {
			// The direction changed. For example:
			//   a ASCENDING, b DESCENDING, c ASCENDING
			//   (a, b, c) >= (1, 2, 3)
			// We can only use a >= 1 here.
			//
			// TODO(radu): we could support inequalities for cases like this by
			// allowing negation, for example:
			//  (a, -b, c) >= (1, -2, 3)
			//
			// The != operator is an exception where the column directions don't
			// matter. For example, for (a, b, c) != (1, 2, 3) the spans
			// [ - /1/2/2], [1/2/4 - ] apply for any combination of directions.
			break
		}
		prefixLen++
	}
	if prefixLen == 0 {
		c.unconstrained(offset, out)
		return false
	}

	datums := make(tree.Datums, prefixLen)
	for i := range datums {
		datums[i] = memo.ExtractConstDatum(rhs.Elems[i])
	}

	// less is true if the op is < or <= and false if the op is > or >=.
	// boundary is inclusive if the op is <= or >= and exclusive if the op
	// is < or >.
	var less bool
	var boundary constraint.SpanBoundary

	switch e.Op() {
	case opt.NeOp:
		if prefixLen < len(lhs.Elems) {
			// If we have (a, b, c) != (1, 2, 3), we cannot
			// determine any constraint on (a, b).
			c.unconstrained(offset, out)
			return false
		}
		key := constraint.MakeCompositeKey(datums...)
		c.singleSpan(offset, emptyKey, includeBoundary, key, excludeBoundary, false /* swap */, out)
		var other constraint.Constraint
		c.singleSpan(offset, key, excludeBoundary, emptyKey, includeBoundary, false /* swap */, &other)
		out.UnionWith(c.ctx, c.evalCtx, &other)
		// If any columns are nullable, the spans could include unwanted NULLs.
		// For example, for
		//   (@1, @2, @3) != (1, 2, 3)
		// we need to exclude tuples like
		//   (1, NULL, NULL)
		//   (NULL, 2, 3)
		//
		// But note that some tuples with NULLs can satisfy the condition, e.g.
		//   (5, NULL, NULL)
		//   (NULL, 5, 5)
		tight = true
		for i := 0; i < prefixLen; i++ {
			if c.isNullable(offset + i) {
				tight = false
				break
			}
		}
		return tight

	case opt.LtOp:
		less, boundary = true, excludeBoundary
	case opt.LeOp:
		less, boundary = true, includeBoundary
	case opt.GtOp:
		less, boundary = false, excludeBoundary
	case opt.GeOp:
		less, boundary = false, includeBoundary
	default:
		panic(errors.AssertionFailedf("unsupported op %s", errors.Safe(e.Op())))
	}

	// The spans are "tight" unless we used just a prefix.
	tight = (prefixLen == len(lhs.Elems))

	if nullVal {
		// NULL is treated semantically as "unknown value", so
		//   (1, 2) > (1, NULL) is NULL,
		// but
		//   (2, 2) > (1, NULL) is true.
		//
		// So either of these constraints:
		//   (a, b) > (1, NULL)
		//   (a, b) >= (1, NULL)
		// is true if and only if a > 1.
		boundary = excludeBoundary
		tight = true
	} else if !tight {
		// If we only keep a prefix, exclusive inequalities become inclusive.
		// For example:
		//   (a, b, c) > (1, 2, 3) becomes (a, b) >= (1, 2)
		boundary = includeBoundary
	}

	// We use notNullStartKey to disallow NULLs on the first column.
	startKey, startBoundary := c.notNullStartKey(offset)
	endKey, endBoundary := emptyKey, includeBoundary
	if less {
		endKey, endBoundary = constraint.MakeCompositeKey(datums...), boundary
	} else {
		startKey, startBoundary = constraint.MakeCompositeKey(datums...), boundary
	}

	// Consider (a, b, c) <= (1, 2, 3).
	//
	// If the columns are not null, the condition is equivalent to
	// the span [ - /1/2/3].
	//
	// If column a is nullable, the condition is equivalent to the
	// span (/NULL - /1/2/3].
	//
	// However, if column b or c is nullable, we still have to filter
	// out the NULLs on those columns, so whatever span we generate is
	// not "tight". For example, the span (/NULL - /1/2/3] can contain
	// (1, NULL, NULL) which is not <= (1, 2, 3).
	// TODO(radu): we could generate multiple spans:
	//   (/NULL - /0], (/1/NULL - /1/1], (/1/2/NULL, /1/2/3]
	//
	// If the condition is > or >= this is not a problem. For example
	// (a, b, c) >= (1, 2, 3) has the span [/1/2/3 - ] which excludes
	// any values of the form (1, NULL, x) or (1, 2, NULL). Other values
	// with NULLs like (2, NULL, NULL) are ok because
	// (2, NULL, NULL) >= (1, 2, 3).
	// Note that if the direction is descending, the handling of < and > flips.
	if tight && (less != descending) {
		for i := 1; i < prefixLen; i++ {
			if c.isNullable(offset + i) {
				tight = false
				break
			}
		}
	}
	c.singleSpan(offset, startKey, startBoundary, endKey, endBoundary, descending, out)
	return tight
}

// makeSpansForTupleIn creates spans for index columns starting at
// <offset> from a tuple IN tuple expression, for example:
//
//	(a, b, c) IN ((1, 2, 3), (4, 5, 6))
//
// Assumes that both sides are tuples.
// The <tight> return value indicates if the spans are exactly equivalent
// to the expression (and not weaker).
func (c *indexConstraintCtx) makeSpansForTupleIn(
	offset int, e opt.Expr, out *constraint.Constraint,
) (tight bool) {
	lhs, rhs := e.Child(0).(*memo.TupleExpr), e.Child(1).(*memo.TupleExpr)

	// Find the longest prefix of columns starting at <offset> which is contained
	// in the left-hand tuple; tuplePos[i] is the position of column <offset+i> in
	// the tuple.
	var tuplePos []int
	for i := offset; i < len(c.columns); i++ {
		found := false
		for j, child := range lhs.Elems {
			if c.isIndexColumn(child, i) {
				tuplePos = append(tuplePos, j)
				found = true
				break
			}
		}
		if !found {
			break
		}
	}
	if len(tuplePos) == 0 {
		c.unconstrained(offset, out)
		return false
	}

	// If the tuple has more elements than the span limit, return unconstrained.
	if c.spanLimit > 0 && len(rhs.Elems) > c.spanLimit {
		log.VEventf(c.ctx, 2,
			"not building spans for tuple: has %d elements, exceeds optimizer_span_limit of %d",
			len(rhs.Elems), c.spanLimit,
		)
		c.unconstrained(offset, out)
		return false
	}

	// Create a span for each (tuple) value inside the right-hand side tuple.
	keyCtx := &c.keyCtx[offset]
	var spans constraint.Spans
	var sp constraint.Span
	spans.Alloc(len(rhs.Elems))
	for _, child := range rhs.Elems {
		valTuple, ok := child.(*memo.TupleExpr)
		if !ok {
			c.unconstrained(offset, out)
			return false
		}
		vals := make(tree.Datums, len(tuplePos))
		for i, pos := range tuplePos {
			val := valTuple.Elems[pos]
			if !opt.IsConstValueOp(val) {
				c.unconstrained(offset, out)
				return false
			}
			datum := memo.ExtractConstDatum(val)
			if !c.verifyType(offset+i, datum.ResolvedType()) {
				c.unconstrained(offset, out)
				return false
			}
			vals[i] = datum
		}
		containsNull := false
		for _, d := range vals {
			containsNull = containsNull || (d == tree.DNull)
		}
		// If the tuple contains a NULL, ignore it (it can't match any values).
		if !containsNull {
			key := constraint.MakeCompositeKey(vals...)
			sp.Init(key, includeBoundary, key, includeBoundary)
			spans.Append(&sp)
		}
	}

	// Sort and de-duplicate the values.
	// We don't rely on the sorted order of the right-hand side tuple because it's
	// only useful if all of the following are met:
	//  - we use all columns in the tuple, i.e. len(tuplePos) = lhs.ChildCount().
	//  - the columns are in the right order, i.e. tuplePos[i] = i.
	//  - the columns have the same directions
	// Note that SortAndMerge exits quickly if the ordering is already correct.
	spans.SortAndMerge(keyCtx)
	out.Init(keyCtx, &spans)
	// The spans are "tight" unless we used just a prefix.
	return len(tuplePos) == len(lhs.Elems)
}

// makeSpansForExpr creates spans for index columns starting at <offset>
// from the given expression.
//
// The <tight> return value indicates if the spans are exactly equivalent to the
// expression (and not weaker). See simplifyFilter for more information.
func (c *indexConstraintCtx) makeSpansForExpr(
	offset int, e opt.Expr, out *constraint.Constraint,
) (tight bool) {

	if opt.IsConstValueOp(e) {
		datum := memo.ExtractConstDatum(e)
		if datum == tree.DBoolFalse || datum == tree.DNull {
			// Condition is never true.
			c.contradiction(offset, out)
			return true
		}
		c.unconstrained(offset, out)
		return datum == tree.DBoolTrue
	}

	// Attempt to build a single tight constraint from a scalar expression and use
	// it to derive predicates/constraints on computed columns.
	if !c.skipComputedColPredDerivation &&
		c.evalCtx.SessionData().OptimizerUseImprovedComputedColumnFiltersDerivation &&
		c.computedColSet.Intersects(c.keyCols) &&
		c.computedColInSuffix(offset) {
		switch t := e.(type) {
		case *memo.FiltersExpr, *memo.FiltersItem, *memo.AndExpr, *memo.OrExpr:
		// Skip over scalar expressions that are not conditions, require special
		// handling, like OR or AND.
		case opt.ScalarExpr:
			// Attempt to build a single tight constraint from the IN expression.
			constraints, tightConstraints :=
				memo.BuildConstraints(c.ctx, t, c.md, c.evalCtx, true /* skipExtraConstraints */)
			if tightConstraints && constraints.Length() == 1 {
				// Attempt to convert the constraint into a disjunction of ANDed IS
				// predicates, with additional derived IS conjuncts on computed
				// columns based on columns in the constraint spans.
				// TODO(mgartner): Modify CombineComputedColFilters to build a
				// `Constraint` or `constraint.Set` directly instead of building
				// a filter and calling `makeSpansForExpr`.
				disjunctions := norm.CombineComputedColFilters(
					c.computedCols,
					c.keyCols,
					c.colsInComputedColsExpressions,
					constraints.Constraint(0),
					c.factory,
				)
				if len(disjunctions) > 0 {
					// All disjunctions fully represent the original condition
					// plus derived predicates, so we only have to make spans on
					// the list of disjunctions.
					origSkip := c.skipComputedColPredDerivation
					c.skipComputedColPredDerivation = true
					defer func() { c.skipComputedColPredDerivation = origSkip }()
					localTight := c.binaryMergeSpansForOr(offset, disjunctions, out)
					return localTight
				}
			}
		}
	}
	switch t := e.(type) {
	case *memo.FiltersExpr:
		switch len(*t) {
		case 0:
			c.unconstrained(offset, out)
			return true
		case 1:
			return c.makeSpansForExpr(offset, (*t)[0].Condition, out)
		default:
			return c.makeSpansForAnd(offset, t, out)
		}

	case *memo.FiltersItem:
		// Pass through the call.
		return c.makeSpansForExpr(offset, t.Condition, out)

	case *memo.AndExpr:
		return c.makeSpansForAnd(offset, t, out)

	case *memo.OrExpr:
		return c.makeSpansForOr(offset, t, out)

	case *memo.VariableExpr:
		// Support (@1) as (@1 = TRUE) if @1 is boolean.
		if c.colType(offset).Family() == types.BoolFamily && c.isIndexColumn(t, offset) {
			return c.makeSpansForSingleColumnDatum(offset, opt.EqOp, tree.DBoolTrue, out)
		}

	case *memo.NotExpr:
		// Support (NOT @1) as (@1 = FALSE) if @1 is boolean.
		if c.colType(offset).Family() == types.BoolFamily && c.isIndexColumn(t.Input, offset) {
			return c.makeSpansForSingleColumnDatum(offset, opt.EqOp, tree.DBoolFalse, out)
		}

	case *memo.RangeExpr:
		return c.makeSpansForExpr(offset, t.And, out)
	}

	// Support e as (c = TRUE) if c is an indexed, boolean, computed expression
	// equivalent to e. This is similar to the VariableExpr case above.
	if c.colType(offset).Family() == types.BoolFamily && c.isExpressionIndexColumn(e, offset) {
		return c.makeSpansForSingleColumnDatum(offset, opt.EqOp, tree.DBoolTrue, out)
	}

	if e.ChildCount() < 2 {
		c.unconstrained(offset, out)
		return false
	}
	child0, child1 := e.Child(0), e.Child(1)

	// Check for an operation where the left-hand side is an
	// indexed var for this column.
	if c.isIndexColumn(child0, offset) {
		tight := c.makeSpansForSingleColumn(offset, e.Op(), child1, out)
		if !out.IsUnconstrained() || tight {
			return tight
		}
		// We couldn't get any constraints for the column; see if we can at least
		// deduce a not-NULL constraint.
		if c.isNullable(offset) && opt.BoolOperatorRequiresNotNullArgs(e.Op()) {
			c.makeNotNullSpan(offset, out)
			return false
		}
	}
	// Check for tuple operations.
	if child0.Op() == opt.TupleOp && child1.Op() == opt.TupleOp {
		switch e.Op() {
		case opt.LtOp, opt.LeOp, opt.GtOp, opt.GeOp, opt.NeOp:
			// Tuple inequality.
			return c.makeSpansForTupleInequality(offset, e, out)
		case opt.InOp:
			// Tuple IN tuple.
			return c.makeSpansForTupleIn(offset, e, out)
		}
	}

	// Last resort: for conditions like a > b, our column can appear on the right
	// side. We can deduce a not-null constraint from such conditions.
	if c.isNullable(offset) && c.isIndexColumn(child1, offset) &&
		opt.BoolOperatorRequiresNotNullArgs(e.Op()) {
		c.makeNotNullSpan(offset, out)
		return false
	}

	c.unconstrained(offset, out)
	return false
}

// makeSpansForAnd calculates spans for an AndOp or FiltersOp.
func (c *indexConstraintCtx) makeSpansForAnd(
	offset int, e opt.Expr, out *constraint.Constraint,
) (tight bool) {
	// We need to handle both FiltersExpr and AndExpr. In FiltersExpr, we already
	// have a list of conjuncts. But AndExpr is a binary operator so we may have
	// nested Ands; we collect all the conjuncts in this case.
	//
	// Note that the common case is Filters; we only see And when it is part of a
	// larger filter (e.g. an Or).
	var filters memo.FiltersExpr
	if f, ok := e.(*memo.FiltersExpr); ok {
		filters = *f
	} else {
		filters = make(memo.FiltersExpr, 0, 2)
		var collectConjunctions func(e opt.ScalarExpr)
		collectConjunctions = func(e opt.ScalarExpr) {
			if and, ok := e.(*memo.AndExpr); ok {
				collectConjunctions(and.Left)
				collectConjunctions(and.Right)
			} else {
				filters = append(filters, memo.FiltersItem{Condition: e})
			}
		}
		collectConjunctions(e.(*memo.AndExpr))
	}

	// tightDeltaMap maps each filter to the relative index column offset at which
	// we generated tight constraints for that expression (if any).
	// Note that it is not possible for a given condition to generate tight
	// constraints at different column offsets.
	var tightDeltaMap util.FastIntMap

	// TODO(radu): sorting the expressions by the variable index, or pre-building
	// a map could help here.
	tight = c.makeSpansForExpr(offset, filters[0].Condition, out)
	if tight {
		tightDeltaMap.Set(0, 0)
	}
	var exprConstraint constraint.Constraint
	for i := 1; i < len(filters); i++ {
		filterTight := c.makeSpansForExpr(offset, filters[i].Condition, &exprConstraint)
		if filterTight {
			tightDeltaMap.Set(i, 0)
		}
		tight = tight && filterTight
		out.IntersectWith(c.ctx, c.evalCtx, &exprConstraint)
	}

	// Attempt to intersect single-column tight constraints across conjuncts for
	// columns referenced by computed columns (e.g. a >= 1 AND a < 5 on a
	// hash-sharded index) so CombineComputedColFilters can fold small discrete
	// ranges into exact computed-column spans (e.g. only the needed buckets).
	if !c.skipComputedColPredDerivation &&
		c.evalCtx.SessionData().OptimizerUseImprovedComputedColumnFiltersDerivation &&
		c.computedColSet.Intersects(c.keyCols) &&
		c.computedColInSuffix(offset) {
		type colGroup struct {
			combined *constraint.Constraint
			indices  []int
		}
		var groups map[opt.ColumnID]*colGroup
		for i := range filters {
			cs, isTight := memo.BuildConstraints(
				c.ctx, filters[i].Condition, c.md, c.evalCtx, true, /* skipExtraConstraints */
			)
			if !isTight || cs.Length() != 1 {
				continue
			}
			con := cs.Constraint(0)
			if con.Columns.Count() != 1 {
				continue
			}
			colID := con.Columns.Get(0).ID()
			if !c.colsInComputedColsExpressions.Contains(colID) {
				continue
			}
			if groups == nil {
				groups = make(map[opt.ColumnID]*colGroup)
			}
			g, exists := groups[colID]
			if !exists {
				groups[colID] = &colGroup{combined: con, indices: []int{i}}
			} else {
				g.combined.IntersectWith(c.ctx, c.evalCtx, con)
				g.indices = append(g.indices, i)
			}
		}
		for _, g := range groups {
			if len(g.indices) < 2 || g.combined.IsContradiction() || g.combined.IsUnconstrained() {
				continue
			}
			disjunctions := norm.CombineComputedColFilters(
				c.computedCols,
				c.keyCols,
				c.colsInComputedColsExpressions,
				g.combined,
				c.factory,
			)
			if len(disjunctions) == 0 {
				continue
			}
			origSkip := c.skipComputedColPredDerivation
			c.skipComputedColPredDerivation = true
			var derivedConstraint constraint.Constraint
			derivedTight := c.binaryMergeSpansForOr(offset, disjunctions, &derivedConstraint)
			c.skipComputedColPredDerivation = origSkip

			out.IntersectWith(c.ctx, c.evalCtx, &derivedConstraint)
			if derivedTight {
				for _, idx := range g.indices {
					tightDeltaMap.Set(idx, 0)
				}
			}
		}
		if len(groups) > 0 && !tight {
			allTight := true
			for i := range filters {
				if _, ok := tightDeltaMap.Get(i); !ok {
					allTight = false
					break
				}
			}
			tight = allTight
		}
	}

	if out.IsUnconstrained() {
		return tight
	}
	if tight {
		return true
	}

	// Now we try to refine the result with constraints on suffixes of the index
	// columns (i.e. higher offsets).
	// TODO(radu): we should be able to get the constraints for all offsets in a
	// single traversal of the subtree.
	var ofsC constraint.Constraint
	numIterations := 0
	for delta := 0; ; {
		// In each iteration, we try to extend keys with constraints for the offset
		// that corresponds to where the key ends. We can skip offsets at which no
		// keys end.
		// To calculate this, we get the minimum length of any key that doesn't end
		// at or after the current offset.
		minLen := len(c.columns)
		for j := 0; j < out.Spans.Count(); j++ {
			sp := out.Spans.Get(j)
			l := sp.StartKey().Length()
			if l > delta && minLen > l {
				minLen = l
			}
			l = sp.EndKey().Length()
			if l > delta && minLen > l {
				minLen = l
			}
		}
		delta = minLen
		if offset+delta >= len(c.columns) {
			break
		}

		var tightFilters util.FastIntMap
		tight := c.makeSpansForExpr(offset+delta, filters[0].Condition, &ofsC)
		if tight {
			tightFilters.Set(0, delta)
		}
		for j := 1; j < len(filters); j++ {
			tight := c.makeSpansForExpr(offset+delta, filters[j].Condition, &exprConstraint)
			if tight {
				tightFilters.Set(j, delta)
			}
			ofsC.IntersectWith(c.ctx, c.evalCtx, &exprConstraint)
		}
		// If combining could produce more spans than the limit (e.g. via
		// cross-product of exact-match prefix spans with suffix spans), skip the
		// suffix extension.
		if c.spanLimit > 0 && out.Spans.Count()*ofsC.Spans.Count() > c.spanLimit {
			log.VEventf(c.ctx, 2,
				"limiting index span tightness: combining %d spans with %d suffix spans could exceed optimizer_span_limit of %d",
				out.Spans.Count(), ofsC.Spans.Count(), c.spanLimit,
			)
			break
		}
		// Record tightness after we've confirmed we'll actually combine.
		tightFilters.ForEach(func(j, delta int) {
			tightDeltaMap.Set(j, delta)
		})
		out.Combine(c.ctx, c.evalCtx, &ofsC, c.checkCancellation)
		numIterations++
		// In case we can't exit this loop, allow the cancel checker to cancel
		// this query.
		if (numIterations % constraint.CancelCheckInterval) == 0 {
			c.checkCancellation()
		}
	}

	// It's hard in the most general case to determine if the constraints are
	// tight. But we can cover a lot of cases using the following sufficient
	// condition:
	//  - let `prefix` be the longest prefix of columns for which all spans have the
	//    same start and end value (see Constraint.Prefix).
	//  - every filter must have generated tight spans for a set of columns
	//    starting at an offset that is at most `prefix`.
	//
	// This is because the Combine call above can only keep the constraints tight
	// if it is "appending" to single-value spans.
	prefix := out.Prefix(c.ctx, c.evalCtx)
	for i := range filters {
		delta, ok := tightDeltaMap.Get(i)
		if !ok || delta > prefix {
			return false
		}
	}
	return true
}

// makeSpansForOr calculates spans for a contiguous chain of OrOps.
func (c *indexConstraintCtx) makeSpansForOr(
	offset int, e opt.Expr, out *constraint.Constraint,
) (tight bool) {
	or := e.(*memo.OrExpr)
	disjunctions := memo.CollectContiguousOrExprs(or)
	return c.binaryMergeSpansForOr(offset, disjunctions, out)
}

// binaryMergeSpansForOr builds and merges the spans for disjunctions with a
// given offset using divide and conquer.
func (c *indexConstraintCtx) binaryMergeSpansForOr(
	offset int, disjunctions []opt.ScalarExpr, out *constraint.Constraint,
) (tight bool) {
	size := len(disjunctions)
	if size == 1 {
		tight := c.makeSpansForExpr(offset, disjunctions[0], out)
		return tight
	}
	mid := size / 2
	left := disjunctions[:mid]
	right := disjunctions[mid:]
	var rightConstraint constraint.Constraint

	tightLeft := c.binaryMergeSpansForOr(offset, left, out)
	if out.IsUnconstrained() {
		// If spans can't be generated for the left child, exit early.
		c.unconstrained(offset, out)
		return false
	}
	tightRight := c.binaryMergeSpansForOr(offset, right, &rightConstraint)
	if rightConstraint.IsUnconstrained() {
		// If spans can't be generated for the right child, exit early.
		c.unconstrained(offset, out)
		return false
	}
	out.UnionWith(c.ctx, c.evalCtx, &rightConstraint)

	// The OR is "tight" if both constraints were tight.
	return tightLeft && tightRight
}

// getMaxSimplifyPrefix finds the longest prefix (maxSimplifyPrefix) such that
// every span has the same first maxSimplifyPrefix values for the start and end
// key. For example, for:
//
//	[/1/2/3 - /1/2/4]
//	[/2/3/4 - /2/3/4]
//
// the longest prefix is 2.
//
// This prefix is significant for filter simplification: we can only
// drop an expression based on its spans if the offset is at most
// maxSimplifyPrefix. Examples:
//
//	Filter:           @1 = 1 AND @2 >= 5
//	Spans:            [/1/5 - /1]
//	Remaining filter: <none>
//	Here maxSimplifyPrefix is 1; we can drop @2 >= 5 from the filter.
//
//	Filter:           @1 >= 1 AND @1 <= 3 AND @2 >= 5
//	Spans:            [/1/5 - /3]
//	Remaining filter: @2 >= 5
//	Here maxSimplifyPrefix is 0; we cannot drop @2 >= 5. Because the span
//	contains more than one value for the first column, there are areas where
//	the condition needs to be checked, e.g for /2/0 to /2/4.
//
//	Filter:           (@1, @2) IN ((1, 1), (2, 2)) AND @3 >= 3 AND @4 = 4
//	Spans:            [/1/1/3/4 - /1/1]
//	                  [/2/2/3/4 - /2/2]
//	Remaining filter: @4 = 4
//	Here maxSimplifyPrefix is 2; we can drop the IN and @3 >= 3 but we can't
//	drop @4 = 4.
func (c *indexConstraintCtx) getMaxSimplifyPrefix(idxConstraint *constraint.Constraint) int {
	maxOffset := len(c.columns) - 1
	for i := 0; i < idxConstraint.Spans.Count(); i++ {
		sp := idxConstraint.Spans.Get(i)
		j := 0
		// Find the longest prefix of equal values.
		for ; j < sp.StartKey().Length() && j < sp.EndKey().Length(); j++ {
			if cmp, err := sp.StartKey().Value(j).Compare(c.ctx, c.evalCtx, sp.EndKey().Value(j)); err != nil {
				panic(err)
			} else if cmp != 0 {
				break
			}
		}
		if j == 0 {
			return 0
		}
		if maxOffset > j {
			maxOffset = j
		}
	}
	return maxOffset
}

// simplifyFilter removes parts of the filter that are satisfied by the spans. It
// is best-effort. Returns nil if there is no remaining filter.
//
// Can return an opt.TrueOp.
//
// We use an approach based on spans: we have the generated spans for the entire
// filter; for each sub-expression, we use existing code to generate spans for
// that sub-expression and see if we can prove that the sub-expression is always
// true when the space is restricted to the spans for the entire filter.
//
// The following conditions are (together) sufficient for a sub-expression to be
// true:
//
//   - the spans generated for this sub-expression are equivalent to the
//     expression; we call such spans "tight". For example the condition
//     `@1 >= 1` results in span `[/1 - ]` which is tight: inside this span, the
//     condition is always true. On the other hand, if we have an index on
//     @1,@2,@3 and condition `(@1, @3) >= (1, 3)`, the generated span is
//     `[/1 - ]` which is not tight: we still need to verify the condition on @3
//     inside this span.
//
//   - the spans for the entire filter are completely contained in the (tight)
//     spans for this sub-expression. In this case, there can be no rows that are
//     inside the filter span but outside the expression span.
//
//     For example: `@1 = 1 AND @2 = 2` with span `[/1/2 - /1/2]`. When looking
//     at sub-expression `@1 = 1` and its span `[/1 - /1]`, we see that it
//     contains the filter span `[/1/2 - /1/2]` and thus the condition is always
//     true inside `[/1/2 - /1/2`].  For `@2 = 2` we have the span `[/2 - /2]`
//     but this span refers to the second index column (so it's actually
//     equivalent to a collection of spans `[/?/2 - /?/2]`); the only way we can
//     compare it against the filter span is if the latter restricts the previous
//     column to a single value (which it does in this case; this is determined
//     by getMaxSimplifyPrefix). So `[/1/2 - /1/2]` is contained in the
//     expression span and we can simplify `@2 = 2` to `true`.
//
// nestedUnderOrExpr indicates if we are processing a ScalarExpr which is the child
// of an OrExpr.
func (c *indexConstraintCtx) simplifyFilter(
	scalar opt.ScalarExpr,
	final *constraint.Constraint,
	maxSimplifyPrefix int,
	nestedUnderOrExpr bool,
) opt.ScalarExpr {
	// Special handling for And, Range.
	switch t := scalar.(type) {
	case *memo.AndExpr:
		left := c.simplifyFilter(t.Left, final, maxSimplifyPrefix, false /* nestedUnderOrExpr */)
		right := c.simplifyFilter(t.Right, final, maxSimplifyPrefix, false /* nestedUnderOrExpr */)
		return c.factory.ConstructAnd(left, right)

	case *memo.RangeExpr:
		return c.factory.ConstructRange(c.simplifyFilter(t.And, final, maxSimplifyPrefix, false /* nestedUnderOrExpr */))
	}

	// We try to create tight spans for the expression (as allowed by
	// maxSimplifyPrefix), and check if the condition is implied by the final
	// spans. See getMaxSimplifyPrefix for more information.
	// makeSpansForExpr processes an entire contiguous chain of OrExprs, so for
	// OrExprs, only call it on the top-most OrExpr.
	if scalar.Op() != opt.OrOp || !nestedUnderOrExpr {
		for offset := 0; offset <= maxSimplifyPrefix; offset++ {
			var cExpr constraint.Constraint
			tight := c.makeSpansForExpr(offset, scalar, &cExpr)

			if !tight {
				continue
			}
			for i := 0; i < final.Spans.Count(); i++ {
				sp := *final.Spans.Get(i)
				if offset > 0 {
					sp.CutFront(offset)
				}
				if !cExpr.ContainsSpan(c.ctx, c.evalCtx, &sp) {
					// We won't get another tight constraint at another offset.
					return scalar
				}
			}

			// The final spans are a subset of the spans for this expression; there
			// is no need for a remaining filter for this condition.
			return memo.TrueSingleton
		}
	}

	// Special handling for Or.
	switch t := scalar.(type) {
	case *memo.OrExpr:
		left := c.simplifyFilter(t.Left, final, maxSimplifyPrefix, true /* nestedUnderOrExpr */)
		right := c.simplifyFilter(t.Right, final, maxSimplifyPrefix, true /* nestedUnderOrExpr */)
		return c.factory.ConstructOr(left, right)
	}
	return scalar
}

// Instance is used to generate index constraints from a scalar boolean filter
// expression.
//
// Sample usage:
//
//	var ic Instance
//	if err := ic.Init(...); err != nil {
//	  ..
//	}
//	spans, ok := ic.Spans()
//	remFilterGroup := ic.RemainingFilters()
//	remFilter := o.Optimize(remFilterGroup, &opt.PhysicalProps{})
type Instance struct {
	indexConstraintCtx

	requiredFilters memo.FiltersExpr
	// allFilters includes requiredFilters along with optional filters that don't
	// need to generate remaining filters (see Instance.Init()).
	allFilters memo.FiltersExpr

	constraint             constraint.Constraint
	consolidatedConstraint constraint.Constraint
	tight                  bool
	initialized            bool
	consolidated           bool
}

// Init processes the filters and calculates the spans.
//
// Optional filters are filters that can be used for determining spans, but
// they need not generate remaining filters. This is e.g. used for check
// constraints that can help generate better spans but don't actually need to be
// enforced.
//
// spanLimit limits the number of spans that will be generated during constraint
// building. When a span-generating operation would produce more spans than this
// limit, the constraint builder returns a looser result instead (in some cases
// fully unconstrained). A value of 0 means no limit.
func (ic *Instance) Init(
	ctx context.Context,
	requiredFilters memo.FiltersExpr,
	optionalFilters memo.FiltersExpr,
	columns []opt.OrderingColumn,
	notNullCols opt.ColSet,
	computedCols map[opt.ColumnID]opt.ScalarExpr,
	colsInComputedColsExpressions opt.ColSet,
	consolidate bool,
	evalCtx *eval.Context,
	factory *norm.Factory,
	ps partition.PrefixSorter,
	spanLimit int,
	checkCancellation func(),
) {
	// This initialization pattern ensures that fields are not unwittingly
	// reused. Field reuse must be explicit.
	*ic = Instance{
		requiredFilters: requiredFilters,
	}
	if len(optionalFilters) == 0 {
		ic.allFilters = requiredFilters
	} else {
		// Force allocation of a bigger slice.
		// TODO(radu): we should keep the required and optional filters separate and
		// add a helper for iterating through all of them.
		ic.allFilters = requiredFilters[:len(requiredFilters):len(requiredFilters)]
		ic.allFilters = append(ic.allFilters, optionalFilters...)
	}
	ic.indexConstraintCtx.init(ctx, columns, notNullCols, computedCols, colsInComputedColsExpressions, evalCtx, factory, spanLimit, checkCancellation)
	ic.tight = ic.makeSpansForExpr(0 /* offset */, &ic.allFilters, &ic.constraint)

	// Note: If consolidate is true, we only consolidate spans at the
	// end; consolidating partial results can lead to worse spans, for example:
	//   a IN (1, 2) AND b = 4
	//
	// We want this to be:
	//   [/1/4 - /1/4]
	//   [/2/4 - /2/4]
	//
	// If we eagerly consolidate the spans for a, we would get loose spans:
	//   [/1/4 - /2/4]
	//
	// We also want to remember the original spans because the filter
	// simplification code works better with them. For example:
	//   @1 = 1 AND @2 IN (1, 2)
	// The filter simplification code is able to simplify both expressions
	// if we have the spans [/1/1 - /1/1], [/1/2 - /1/2] but not if
	// we have [/1/1 - /1/2].
	if consolidate {
		ic.consolidatedConstraint = ic.constraint
		ic.consolidatedConstraint.ConsolidateSpans(ctx, evalCtx, ps)
		ic.consolidated = true
	}
	ic.initialized = true
}

// Constraint shallow-copies the constraint created by Init into c. Panics if
// Init wasn't called, or if a consolidated constraint was not built because
// consolidate=false was passed as an argument to Init.
//
// This method is designed specifically to avoid returning a reference to
// Instance.consolidatedConstraint. If it did so, the entire Instance could not
// be GC'd while the reference lived.
func (ic *Instance) Constraint(c *constraint.Constraint) {
	if !ic.initialized {
		panic(errors.AssertionFailedf("Init was not called"))
	}
	if !ic.consolidated {
		panic(errors.AssertionFailedf("Init was called with consolidate=false"))
	}
	*c = ic.consolidatedConstraint
}

// UnconsolidatedConstraint shallow-copies the unconsolidated constraint created
// by Init into c. Panics if Init wasn't called.
//
// This method is designed specifically to avoid returning a reference to
// Instance.constraint. If it did so, the entire Instance could not be GC'd
// while the reference lived.
func (ic *Instance) UnconsolidatedConstraint(c *constraint.Constraint) {
	if !ic.initialized {
		panic(errors.AssertionFailedf("Init was not called"))
	}
	*c = ic.constraint
}

// RemainingFilters calculates a simplified FiltersExpr that needs to be applied
// within the returned Spans.
func (ic *Instance) RemainingFilters() memo.FiltersExpr {
	if ic.tight || ic.constraint.IsContradiction() {
		// The spans are "tight", or we have a contradiction; there is no remaining filter.
		return memo.TrueFilter
	}
	if ic.constraint.IsUnconstrained() {
		return ic.requiredFilters
	}
	var newFilters memo.FiltersExpr
	for i := range ic.requiredFilters {
		prefix := ic.getMaxSimplifyPrefix(&ic.constraint)
		condition := ic.simplifyFilter(ic.requiredFilters[i].Condition, &ic.constraint, prefix, false /* nestedUnderOrExpr */)
		if condition.Op() != opt.TrueOp {
			if newFilters == nil {
				newFilters = make(memo.FiltersExpr, 0, len(ic.requiredFilters))
			}
			newFilters = append(newFilters, ic.factory.ConstructFiltersItem(condition))
		}
	}
	return newFilters
}

type indexConstraintCtx struct {
	md *opt.Metadata

	columns []opt.OrderingColumn

	// keyCols is the set of index key columns and contains the same set of
	// columns as present in the columns slice above.
	keyCols opt.ColSet

	notNullCols opt.ColSet

	computedCols map[opt.ColumnID]opt.ScalarExpr

	// computedColSet is the full set of computed columns in the table definition,
	// including non-index columns.
	computedColSet opt.ColSet

	// colsInComputedColsExpressions is the set of all columns referenced in the
	// expressions used to build the column data of computed columns.
	colsInComputedColsExpressions opt.ColSet

	// skipComputedColPredDerivation disables computed column predicate derivation
	// independent of the session setting which also controls this, and is
	// generally used to prevent infinite recursion in makeSpansForExpr when
	// processing derived predicates.
	skipComputedColPredDerivation bool

	ctx     context.Context
	evalCtx *eval.Context

	// spanLimit limits the number of spans that will be generated during
	// constraint building. A value of 0 means no limit.
	spanLimit int

	// We pre-initialize the KeyContext for each suffix of the index columns.
	keyCtx []constraint.KeyContext

	factory *norm.Factory

	checkCancellation func()
}

func (c *indexConstraintCtx) init(
	ctx context.Context,
	columns []opt.OrderingColumn,
	notNullCols opt.ColSet,
	computedCols map[opt.ColumnID]opt.ScalarExpr,
	colsInComputedColsExpressions opt.ColSet,
	evalCtx *eval.Context,
	factory *norm.Factory,
	spanLimit int,
	checkCancellation func(),
) {
	var keyCols, computedColSet opt.ColSet
	for _, col := range columns {
		keyCols.Add(col.ID())
	}
	for colID := range computedCols {
		computedColSet.Add(colID)
	}
	// This initialization pattern ensures that fields are not unwittingly
	// reused. Field reuse must be explicit.
	*c = indexConstraintCtx{
		md:                            factory.Metadata(),
		columns:                       columns,
		keyCols:                       keyCols,
		notNullCols:                   notNullCols,
		computedCols:                  computedCols,
		computedColSet:                computedColSet,
		colsInComputedColsExpressions: colsInComputedColsExpressions,
		ctx:                           ctx,
		evalCtx:                       evalCtx,
		spanLimit:                     spanLimit,
		factory:                       factory,
		keyCtx:                        make([]constraint.KeyContext, len(columns)),
		checkCancellation:             checkCancellation,
	}
	for i := range columns {
		c.keyCtx[i].Ctx = ctx
		c.keyCtx[i].EvalCtx = evalCtx
		c.keyCtx[i].Columns.Init(columns[i:])
	}
}

// isIndexColumn returns true if e is an expression that corresponds to index
// column <offset>. The expression can be either
//   - a variable on the index column, or
//   - an expression that matches the computed column expression (if the index
//     column is computed).
func (c *indexConstraintCtx) isIndexColumn(e opt.Expr, offset int) bool {
	if v, ok := e.(*memo.VariableExpr); ok && v.Col == c.columns[offset].ID() {
		return true
	}
	if c.isExpressionIndexColumn(e, offset) {
		return true
	}
	return false
}

// isExpressionIndexColumn returns true if e is computed column expression that
// corresponds to index column <offset>.
func (c *indexConstraintCtx) isExpressionIndexColumn(e opt.Expr, offset int) bool {
	if c.computedCols != nil && e == c.computedCols[c.columns[offset].ID()] {
		return true
	}
	return false
}

// isNullable returns true if the index column <offset> is nullable.
func (c *indexConstraintCtx) isNullable(offset int) bool {
	return !c.notNullCols.Contains(c.columns[offset].ID())
}

// colType returns the type of the index column <offset>.
func (c *indexConstraintCtx) colType(offset int) *types.T {
	return c.md.ColumnMeta(c.columns[offset].ID()).Type
}

// computedColInSuffix returns true if one of the key columns at or after offset
// is a computed column.
func (c *indexConstraintCtx) computedColInSuffix(offset int) bool {
	for _, col := range c.columns[offset:] {
		if c.computedColSet.Contains(col.ID()) {
			return true
		}
	}
	return false
}

// IndexPrefixCols returns a slice of ordering columns for each of the prefix
// columns of the inverted or vector index. It also returns a set of those
// columns that are NOT NULL. If the index is a single-column inverted index,
// the function returns nil ordering columns.
func IndexPrefixCols(
	tabID opt.TableID, index cat.Index,
) (_ []opt.OrderingColumn, notNullCols opt.ColSet) {
	prefixColumnCount := index.PrefixColumnCount()

	// If this is a single-column inverted/vector index, there are no prefix
	// columns.
	if prefixColumnCount == 0 {
		return nil, opt.ColSet{}
	}

	prefixColumns := make([]opt.OrderingColumn, prefixColumnCount)
	for i := range prefixColumns {
		col := index.Column(i)
		colID := tabID.ColumnID(col.Ordinal())
		prefixColumns[i] = opt.MakeOrderingColumn(colID, col.Descending)
		if !col.IsNullable() {
			notNullCols.Add(colID)
		}
	}
	return prefixColumns, notNullCols
}

// ConstrainIndexPrefixCols attempts to build a constraint for the prefix
// columns of the given inverted or vector index. If a constraint is
// successfully built, it is returned along with remaining filters and ok=true.
// The function is only successful if it can generate a constraint where all
// spans have the same start and end keys for all prefix columns. This is
// required for building spans for scanning multi-column inverted/vector indexes
// (see span.Builder.SpansFromInvertedSpans).
//
// TODO(michae2): Accept and use optimizer_span_limit.
func ConstrainIndexPrefixCols(
	ctx context.Context,
	evalCtx *eval.Context,
	factory *norm.Factory,
	columns []opt.OrderingColumn,
	notNullCols opt.ColSet,
	filters memo.FiltersExpr,
	optionalFilters memo.FiltersExpr,
	tabID opt.TableID,
	index cat.Index,
	checkCancellation func(),
) (_ *constraint.Constraint, remainingFilters memo.FiltersExpr, ok bool) {
	tabMeta := factory.Metadata().TableMeta(tabID)
	prefixColumnCount := index.PrefixColumnCount()
	ps := tabMeta.IndexPartitionLocality(index.Ordinal())

	// Consolidation of a constraint converts contiguous spans into a single
	// span. By definition, the consolidated span would have different start and
	// end keys and could not be used for multi-column inverted index scans.
	// Therefore, we only generate and check the unconsolidated constraint,
	// allowing the optimizer to plan multi-column inverted/vector index scans in
	// more cases.
	//
	// For example, the consolidated constraint for (x IN (1, 2, 3)) is:
	//
	//   /x: [/1 - /3]
	//   Prefix: 0
	//
	// The unconsolidated constraint for the same expression is:
	//
	//   /x: [/1 - /1] [/2 - /2] [/3 - /3]
	//   Prefix: 1
	//
	var ic Instance
	ic.Init(
		ctx, filters, optionalFilters,
		columns, notNullCols, tabMeta.ComputedCols,
		tabMeta.ColsInComputedColsExpressions,
		false, /* consolidate */
		evalCtx, factory, ps,
		0, /* spanLimit */
		checkCancellation,
	)
	var c constraint.Constraint
	ic.UnconsolidatedConstraint(&c)
	if c.Prefix(ctx, evalCtx) != prefixColumnCount {
		// The prefix columns must be constrained to single values.
		return nil, nil, false
	}

	return &c, ic.RemainingFilters(), true
}
