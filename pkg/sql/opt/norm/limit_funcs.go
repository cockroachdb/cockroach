// Copyright 2020 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package norm

import (
	"math"

	"github.com/cockroachdb/cockroach/pkg/sql/opt"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/memo"
	"github.com/cockroachdb/cockroach/pkg/sql/opt/props"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
)

// LimitGeMaxRows returns true if the given constant limit value is greater than
// or equal to the max number of rows returned by the input expression.
func (c *CustomFuncs) LimitGeMaxRows(limit tree.Datum, input memo.RelExpr) bool {
	limitVal := int64(*limit.(*tree.DInt))
	maxRows := input.Relational().Cardinality.Max
	return limitVal >= 0 && maxRows < math.MaxUint32 && limitVal >= int64(maxRows)
}

// CanRepresentMaxRows returns true if the given limit value is small enough to
// be tracked by the cardinality system (which uses uint32). Limits >= MaxUint32
// can't be represented, so rules that rely on cardinality tracking to detect
// already-pushed limits should not fire.
func (c *CustomFuncs) CanRepresentMaxRows(limit tree.Datum) bool {
	return int64(*limit.(*tree.DInt)) < math.MaxUint32
}

// JoinPreservesLeftRowsOrIsCrossJoin returns true if pushing a Limit into the
// left input of the join is valid: either the join preserves every left row
// (e.g. LeftJoin or FK InnerJoin), or it is an unfiltered cross join
// (InnerJoin with empty ON filters).
func (c *CustomFuncs) JoinPreservesLeftRowsOrIsCrossJoin(
	join memo.RelExpr, on memo.FiltersExpr,
) bool {
	return c.JoinPreservesLeftRows(join) || (join.Op() == opt.InnerJoinOp && len(on) == 0)
}

// JoinPreservesRightRowsOrIsCrossJoin mirrors
// JoinPreservesLeftRowsOrIsCrossJoin for the right input of an InnerJoin.
func (c *CustomFuncs) JoinPreservesRightRowsOrIsCrossJoin(
	join memo.RelExpr, on memo.FiltersExpr,
) bool {
	return c.JoinPreservesRightRows(join) || (join.Op() == opt.InnerJoinOp && len(on) == 0)
}

// SplitOrderingProjectionsForInput splits projections into:
//   - pushed: non-volatile projections referenced by ordering whose free
//     columns are a subset of input's OutputCols, and
//   - remaining: all other projections.
//
// Returns ok=true if at least one projection can be pushed AND the entire
// ordering can be projected onto input's OutputCols unioned with the pushed
// projection columns.
func (c *CustomFuncs) SplitOrderingProjectionsForInput(
	input memo.RelExpr, projections memo.ProjectionsExpr, ordering props.OrderingChoice,
) (pushed, remaining memo.ProjectionsExpr, ok bool) {
	inputCols := input.Relational().OutputCols
	ordCols := ordering.ColSet()
	var pushedCols opt.ColSet

	for i := range projections {
		item := projections[i]
		sp := item.ScalarProps()
		if ordCols.Contains(item.Col) &&
			!sp.VolatilitySet.HasVolatile() &&
			sp.OuterCols.SubsetOf(inputCols) {
			pushed = append(pushed, item)
			pushedCols.Add(item.Col)
		} else {
			remaining = append(remaining, item)
		}
	}

	if len(pushed) == 0 {
		return nil, nil, false
	}

	availCols := inputCols.Union(pushedCols)
	if !ordering.CanProjectCols(availCols) {
		return nil, nil, false
	}
	return pushed, remaining, true
}

// MaybeLimitCrossJoinOtherInput wraps the other input of a cross join (an
// InnerJoin with empty ON filters) in an unordered Limit when it has no outer
// columns and does not already have a tighter cardinality bound. For non-cross
// joins, it returns other unchanged.
func (c *CustomFuncs) MaybeLimitCrossJoinOtherInput(
	join memo.RelExpr,
	other memo.RelExpr,
	on memo.FiltersExpr,
	limitExpr opt.ScalarExpr,
	limit tree.Datum,
) memo.RelExpr {
	if join.Op() == opt.InnerJoinOp &&
		len(on) == 0 &&
		other.Relational().OuterCols.Empty() &&
		!c.LimitGeMaxRows(limit, other) {
		return c.f.ConstructLimit(other, limitExpr, props.OrderingChoice{})
	}
	return other
}
