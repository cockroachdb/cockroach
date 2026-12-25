// Copyright 2018 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package builtins

import (
	"context"
	"fmt"
	"strings"

	"github.com/cockroachdb/apd/v3"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/util/duration"
	"github.com/cockroachdb/cockroach/pkg/util/ring"
	"github.com/cockroachdb/errors"
)

// indexedValue combines a value from the row with the index of that row.
type indexedValue struct {
	value tree.Datum
	idx   int
}

// slidingWindow maintains a deque of values along with corresponding indices
// based on cmp function:
// for Min behavior, cmp = -a.Compare(b)
// for Max behavior, cmp = a.Compare(b)
//
// It assumes that the frame bounds will never go back, i.e. non-decreasing
// sequences of frame start and frame end indices.
type slidingWindow struct {
	values  ring.Buffer[*indexedValue]
	evalCtx *eval.Context
	cmp     func(context.Context, *eval.Context, tree.Datum, tree.Datum) (int, error)
}

func makeSlidingWindow(
	evalCtx *eval.Context,
	cmp func(context.Context, *eval.Context, tree.Datum, tree.Datum) (int, error),
) *slidingWindow {
	return &slidingWindow{
		evalCtx: evalCtx,
		cmp:     cmp,
	}
}

// add first removes all values that are "smaller or equal" (depending on cmp)
// from the end of the deque and then appends 'iv' to the end. This way, the
// deque always contains unique values sorted in descending order of their
// "priority" (when we encounter duplicates, we always keep the one with the
// largest idx).
func (sw *slidingWindow) add(ctx context.Context, iv *indexedValue) error {
	for i := sw.values.Len() - 1; i >= 0; i-- {
		cmp, err := sw.cmp(ctx, sw.evalCtx, sw.values.Get(i).value, iv.value)
		if err != nil {
			return err
		} else if cmp > 0 {
			break
		}
		sw.values.RemoveLast()
	}
	sw.values.AddLast(iv)
	return nil
}

// removeAllBefore removes all values from the beginning of the deque that have
// indices smaller than given 'idx'. This operation corresponds to shifting the
// start of the frame up to 'idx'.
func (sw *slidingWindow) removeAllBefore(idx int) {
	for sw.values.Len() > 0 && sw.values.Get(0).idx < idx {
		sw.values.RemoveFirst()
	}
}

func (sw *slidingWindow) string() string {
	var builder strings.Builder
	for i := 0; i < sw.values.Len(); i++ {
		builder.WriteString(fmt.Sprintf("(%v, %v)\t", sw.values.Get(i).value, sw.values.Get(i).idx))
	}
	return builder.String()
}

func (sw *slidingWindow) reset() {
	sw.values.Reset()
}

type slidingWindowFunc struct {
	sw      *slidingWindow
	prevEnd int
}

// Compute implements WindowFunc interface.
func (w *slidingWindowFunc) Compute(
	ctx context.Context, evalCtx *eval.Context, wfr *eval.WindowFrameRun,
) (tree.Datum, error) {
	frameStartIdx, err := wfr.FrameStartIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}
	frameEndIdx, err := wfr.FrameEndIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}

	if !wfr.Frame.DefaultFrameExclusion() {
		// We cannot use a sliding window approach because we have a frame
		// exclusion clause - some rows will be in and out of the frame which
		// breaks the necessary assumption, so we fallback to a naive quadratic
		// approach.
		var res tree.Datum
		for idx := frameStartIdx; idx < frameEndIdx; idx++ {
			if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
				return nil, err
			} else if skipped {
				continue
			}
			args, err := wfr.ArgsByRowIdx(ctx, idx)
			if err != nil {
				return nil, err
			}
			if args[0] == tree.DNull {
				// Null value can neither be minimum nor maximum over a window frame
				// with non-null values, so we're not adding them to the sliding window.
				// The case of a window frame with no non-null values is handled below.
				continue
			}
			if res == nil {
				res = args[0]
			} else {
				cmp, err := w.sw.cmp(ctx, evalCtx, args[0], res)
				if err != nil {
					return nil, err
				} else if cmp > 0 {
					res = args[0]
				}
			}
		}
		if res == nil {
			// Spec: the frame is empty, so we return NULL.
			return tree.DNull, nil
		}
		return res, nil
	}

	// We need to discard all values that are no longer in the frame.
	w.sw.removeAllBefore(frameStartIdx)

	// We need to add all values that just entered the frame and have not been
	// added yet.
	for idx := max(w.prevEnd, frameStartIdx); idx < frameEndIdx; idx++ {
		if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
			return nil, err
		} else if skipped {
			continue
		}
		args, err := wfr.ArgsByRowIdx(ctx, idx)
		if err != nil {
			return nil, err
		}
		value := args[0]
		if value == tree.DNull {
			// Null value can neither be minimum nor maximum over a window frame with
			// non-null values, so we're not adding them to the sliding window. The
			// case of a window frame with no non-null values is handled below.
			continue
		}
		err = w.sw.add(ctx, &indexedValue{value: value, idx: idx})
		if err != nil {
			return nil, err
		}
	}
	w.prevEnd = frameEndIdx

	if w.sw.values.Len() == 0 {
		// Spec: the frame is empty, so we return NULL.
		return tree.DNull, nil
	}

	// The datum with "highest priority" within the frame is at the very front
	// of the deque.
	return w.sw.values.GetFirst().value, nil
}

// Reset implements tree.WindowFunc interface.
func (w *slidingWindowFunc) Reset(context.Context) {
	w.prevEnd = 0
	w.sw.reset()
}

// Close implements WindowFunc interface.
func (w *slidingWindowFunc) Close(context.Context, *eval.Context) {
	w.sw = nil
}

// slidingWindowSumFunc applies sliding window approach to summation over
// a frame. It assumes that the frame bounds will never go back, i.e.
// non-decreasing sequences of frame start and frame end indices.
type slidingWindowSumFunc struct {
	agg                eval.AggregateFunc // one of the four SumAggregates
	prevStart, prevEnd int

	// recomputeOnRemove indicates that values leaving the frame cannot be
	// removed by adding their negation, so the sum over the remaining rows is
	// recomputed instead. This is the case for floats: float addition is not
	// invertible (e.g. 1e20 + 1 - 1e20 = 0, and +Inf - +Inf = NaN), so
	// subtracting a value does not restore the previous sum. Postgres also
	// doesn't use an inverse transition for float sum/avg.
	recomputeOnRemove bool

	// lastNonNullIdx is the index of the latest non-null value seen in the
	// sliding window so far. noNonNullSeen indicates non-null values are yet to
	// be seen.
	lastNonNullIdx int
}

const noNonNullSeen = -1

func newSlidingWindowSumFunc(agg eval.AggregateFunc) *slidingWindowSumFunc {
	_, isFloat := agg.(*floatSumAggregate)
	return &slidingWindowSumFunc{
		agg:               agg,
		lastNonNullIdx:    noNonNullSeen,
		recomputeOnRemove: isFloat,
	}
}

// removeAllBefore subtracts the values from all the rows that are no longer in
// the frame (or, if recomputeOnRemove is set, recomputes the sum over the rows
// that remain in the frame).
func (w *slidingWindowSumFunc) removeAllBefore(
	ctx context.Context, evalCtx *eval.Context, wfr *eval.WindowFrameRun,
) error {
	frameStartIdx, err := wfr.FrameStartIdx(ctx, evalCtx)
	if err != nil {
		return err
	}
	if w.recomputeOnRemove {
		if frameStartIdx <= w.prevStart || w.prevStart >= w.prevEnd {
			// No values have left the frame.
			return nil
		}
		// Recompute the sum over the rows that are still in the frame; the rows
		// that just entered the frame are added by the caller.
		w.agg.Reset(ctx)
		for idx := frameStartIdx; idx < w.prevEnd; idx++ {
			if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
				return err
			} else if skipped {
				continue
			}
			args, err := wfr.ArgsByRowIdx(ctx, idx)
			if err != nil {
				return err
			}
			if err = w.agg.Add(ctx, args[0]); err != nil {
				return err
			}
		}
		return nil
	}
	for idx := w.prevStart; idx < frameStartIdx && idx < w.prevEnd; idx++ {
		if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
			return err
		} else if skipped {
			continue
		}
		args, err := wfr.ArgsByRowIdx(ctx, idx)
		if err != nil {
			return err
		}
		value := args[0]
		if value == tree.DNull {
			// Null values do not contribute to the running sum, so there is nothing
			// to subtract once they leave the window frame.
			continue
		}
		switch v := value.(type) {
		case *tree.DInt:
			err = w.agg.Add(ctx, tree.NewDInt(-*v))
		case *tree.DDecimal:
			d := tree.DDecimal{}
			d.Neg(&v.Decimal)
			err = w.agg.Add(ctx, &d)
		case *tree.DFloat:
			err = w.agg.Add(ctx, tree.NewDFloat(-*v))
		case *tree.DInterval:
			err = w.agg.Add(ctx, &tree.DInterval{Duration: duration.Duration{}.Sub(v.Duration)})
		default:
			err = errors.AssertionFailedf("unexpected value %v", v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Compute implements WindowFunc interface.
func (w *slidingWindowSumFunc) Compute(
	ctx context.Context, evalCtx *eval.Context, wfr *eval.WindowFrameRun,
) (tree.Datum, error) {
	frameStartIdx, err := wfr.FrameStartIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}
	frameEndIdx, err := wfr.FrameEndIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}
	if !wfr.Frame.DefaultFrameExclusion() {
		// We cannot use a sliding window approach because we have a frame
		// exclusion clause - some rows will be in and out of the frame which
		// breaks the necessary assumption, so we fallback to a naive quadratic
		// approach.
		w.agg.Reset(ctx)
		for idx := frameStartIdx; idx < frameEndIdx; idx++ {
			if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
				return nil, err
			} else if skipped {
				continue
			}
			args, err := wfr.ArgsByRowIdx(ctx, idx)
			if err != nil {
				return nil, err
			}
			if err = w.agg.Add(ctx, args[0]); err != nil {
				return nil, err
			}
		}
		return w.agg.Result()
	}

	// We need to discard all values that are no longer in the frame.
	if err = w.removeAllBefore(ctx, evalCtx, wfr); err != nil {
		return nil, err
	}

	// We need to sum all values that just entered the frame and have not been
	// added yet.
	for idx := max(w.prevEnd, frameStartIdx); idx < frameEndIdx; idx++ {
		if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
			return nil, err
		} else if skipped {
			continue
		}
		args, err := wfr.ArgsByRowIdx(ctx, idx)
		if err != nil {
			return nil, err
		}
		if args[0] != tree.DNull {
			w.lastNonNullIdx = idx
			err = w.agg.Add(ctx, args[0])
			if err != nil {
				return nil, err
			}
		}
	}

	w.prevStart = frameStartIdx
	w.prevEnd = frameEndIdx
	// If last non-null value has index smaller than the start of the window
	// frame, then only nulls can be in the frame. This holds true as well for
	// the special noNonNullsSeen index.
	onlyNulls := w.lastNonNullIdx < frameStartIdx
	if frameStartIdx == frameEndIdx || onlyNulls {
		// Either the window frame is empty or only null values are in the frame,
		// so we return NULL as per spec.
		return tree.DNull, nil
	}
	return w.agg.Result()
}

// Reset implements tree.WindowFunc interface.
func (w *slidingWindowSumFunc) Reset(ctx context.Context) {
	w.prevStart = 0
	w.prevEnd = 0
	w.lastNonNullIdx = noNonNullSeen
	w.agg.Reset(ctx)
}

// Close implements WindowFunc interface.
func (w *slidingWindowSumFunc) Close(ctx context.Context, _ *eval.Context) {
	w.agg.Close(ctx)
}

// avgWindowFunc uses slidingWindowSumFunc to compute average over a frame.
type avgWindowFunc struct {
	sum *slidingWindowSumFunc
}

// Compute implements WindowFunc interface.
func (w *avgWindowFunc) Compute(
	ctx context.Context, evalCtx *eval.Context, wfr *eval.WindowFrameRun,
) (tree.Datum, error) {
	sum, err := w.sum.Compute(ctx, evalCtx, wfr)
	if err != nil {
		return nil, err
	}
	if sum == tree.DNull {
		// Spec: the frame is empty, so we return NULL.
		return tree.DNull, nil
	}

	frameSize := 0
	frameStartIdx, err := wfr.FrameStartIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}
	frameEndIdx, err := wfr.FrameEndIdx(ctx, evalCtx)
	if err != nil {
		return nil, err
	}
	for idx := frameStartIdx; idx < frameEndIdx; idx++ {
		if skipped, err := wfr.IsRowSkipped(ctx, idx); err != nil {
			return nil, err
		} else if skipped {
			continue
		}
		args, err := wfr.ArgsByRowIdx(ctx, idx)
		if err != nil {
			return nil, err
		}
		if args[0] == tree.DNull {
			// Null values do not count towards the number of rows that contribute
			// to the sum, so we're omitting them from the frame.
			continue
		}
		frameSize++
	}

	switch t := sum.(type) {
	case *tree.DFloat:
		return tree.NewDFloat(*t / tree.DFloat(frameSize)), nil
	case *tree.DDecimal:
		var avg tree.DDecimal
		count := apd.New(int64(frameSize), 0)
		_, err := tree.DecimalCtx.Quo(&avg.Decimal, &t.Decimal, count)
		return &avg, err
	case *tree.DInt:
		dd := tree.DDecimal{}
		dd.SetInt64(int64(*t))
		var avg tree.DDecimal
		count := apd.New(int64(frameSize), 0)
		_, err := tree.DecimalCtx.Quo(&avg.Decimal, &dd.Decimal, count)
		return &avg, err
	case *tree.DInterval:
		return &tree.DInterval{Duration: t.Duration.Div(int64(frameSize))}, nil
	default:
		return nil, errors.AssertionFailedf("unexpected SUM result type: %s", t)
	}
}

// Reset implements tree.WindowFunc interface.
func (w *avgWindowFunc) Reset(ctx context.Context) {
	w.sum.Reset(ctx)
}

// Close implements WindowFunc interface.
func (w *avgWindowFunc) Close(ctx context.Context, evalCtx *eval.Context) {
	w.sum.Close(ctx, evalCtx)
}
