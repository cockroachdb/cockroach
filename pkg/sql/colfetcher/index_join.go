// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package colfetcher

import (
	"context"
	"math"
	"sort"
	"time"

	"github.com/cockroachdb/cockroach/pkg/col/coldata"
	"github.com/cockroachdb/cockroach/pkg/col/typeconv"
	"github.com/cockroachdb/cockroach/pkg/kv"
	"github.com/cockroachdb/cockroach/pkg/kv/kvclient/kvstreamer"
	"github.com/cockroachdb/cockroach/pkg/settings"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/descpb"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/descs"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/fetchpb"
	"github.com/cockroachdb/cockroach/pkg/sql/colexec/colexecspan"
	"github.com/cockroachdb/cockroach/pkg/sql/colexecerror"
	"github.com/cockroachdb/cockroach/pkg/sql/colexecop"
	"github.com/cockroachdb/cockroach/pkg/sql/colmem"
	"github.com/cockroachdb/cockroach/pkg/sql/execinfra"
	"github.com/cockroachdb/cockroach/pkg/sql/execinfrapb"
	"github.com/cockroachdb/cockroach/pkg/sql/execstats"
	"github.com/cockroachdb/cockroach/pkg/sql/memsize"
	"github.com/cockroachdb/cockroach/pkg/sql/row"
	"github.com/cockroachdb/cockroach/pkg/sql/rowcontainer"
	"github.com/cockroachdb/cockroach/pkg/sql/rowenc"
	"github.com/cockroachdb/cockroach/pkg/sql/rowinfra"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/sessiondata"
	"github.com/cockroachdb/cockroach/pkg/sql/sqltelemetry"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/util"
	"github.com/cockroachdb/cockroach/pkg/util/intsets"
	"github.com/cockroachdb/cockroach/pkg/util/metamorphic"
	"github.com/cockroachdb/cockroach/pkg/util/mon"
	"github.com/cockroachdb/cockroach/pkg/util/syncutil"
	"github.com/cockroachdb/cockroach/pkg/util/tracing"
	"github.com/cockroachdb/crlib/crtime"
	"github.com/cockroachdb/errors"
)

// ColIndexJoin operators are used to execute index joins (lookup joins that
// scan the primary index and discard input rows).
type ColIndexJoin struct {
	colexecop.InitHelper
	colexecop.OneInputNode

	state indexJoinState

	// spanAssembler is used to construct the lookup spans for each input batch.
	spanAssembler colexecspan.ColSpanAssembler

	// rowCount tracks the number of rows that we've already buffered spans for
	// in the spanAssembler.
	rowCount int64

	// batch keeps track of the input batch currently being processed; if we only
	// generate spans for a portion of the batch on one iteration, we need to keep
	// a reference to it for the next iteration.
	batch coldata.Batch

	// startIdx keeps track of the index into the current input batch from which
	// the next set of spans should start to be generated. This is necessary
	// because the size of input rows from which spans are generated is limited,
	// and may not correspond to batch boundaries.
	startIdx int

	// scanRowCounts contains the expected and actual number of rows fetched for
	// the current lookup scan. The expected row count is equal to the number of
	// input rows that have been consumed to create the spans. These counts are
	// used to make assertions that prevent returning incorrect results due to
	// index corruption. See assertScanRowCounts() for more details.
	scanRowCounts struct {
		expected int64
		actual   int64
	}

	// limitHintHelper is used in limiting batches of input rows in the presence
	// of hard and soft limits.
	limitHintHelper execinfra.LimitHintHelper

	mem struct {
		// inputBatchSize tracks the size of the rows that have been used to
		// generate spans so far. This is used to prevent memory usage from growing
		// too large.
		inputBatchSize int64

		// inputBatchSizeLimit is a batch size limit for the number of input
		// rows that will be used to form lookup spans for each scan. It is
		// usually equal to the inputBatchSizeLimit metamorphic variable, but it
		// might be lower than that value when low distsql_workmem limit is
		// used.
		inputBatchSizeLimit int64

		// currentBatchSize tracks the size of the current input batch. This
		// provides a shortcut when the entire batch fits in the memory limit.
		currentBatchSize int64

		// constRowSize tracks the portion of the size of each row that remains
		// constant between rows - for example, an int64 column will add 8 bytes to
		// this field.
		constRowSize int64

		// Fields that deal with variable-size types.
		hasVarSizeCols bool
		varSizeVecIdxs intsets.Fast
		byteLikeCols   []*coldata.Bytes
		decimalCols    []coldata.Decimals
		datumCols      []coldata.DatumVec
	}

	flowCtx     *execinfra.FlowCtx
	processorID int32
	cf          *cFetcher
	// fetchSpec describes the index the index joiner looks up rows in. It is
	// owned by the flow's processor spec.
	fetchSpec *fetchpb.IndexFetchSpec
	// txn is the transaction used by the index joiner.
	txn *kv.Txn

	// tracingSpan is created when the stats should be collected for the query
	// execution, and it will be finished when closing the operator.
	tracingSpan *tracing.Span
	execstats.ContentionEventsListener
	execstats.ScanStatsListener
	execstats.TenantConsumptionListener
	mu struct {
		syncutil.Mutex
		// rowsRead contains the number of total rows this ColIndexJoin has
		// returned so far.
		rowsRead int64
	}
	// ResultTypes is the slice of resulting column types from this operator.
	// It should be used rather than the slice of column types from the scanned
	// table because the scan might synthesize additional implicit system columns.
	ResultTypes []*types.T

	// lockingWaitPolicy is the wait policy for the cFetcher's underlying
	// row.KVFetcher.
	lockingWaitPolicy descpb.ScanLockingWaitPolicy

	// maintainOrdering is true when the index join is required to maintain its
	// input ordering, in which case the ordering of the spans cannot be changed.
	maintainOrdering bool

	// usesStreamer indicates whether the ColIndexJoin is using the Streamer
	// API.
	usesStreamer bool
}

var _ ScanOperator = &ColIndexJoin{}

// Init initializes a ColIndexJoin.
func (s *ColIndexJoin) Init(ctx context.Context) {
	if !s.InitHelper.Init(ctx) {
		return
	}
	s.Ctx, s.tracingSpan = execinfra.ProcessorSpan(
		s.Ctx, s.flowCtx, "colindexjoin", s.processorID,
		&s.ContentionEventsListener, &s.ScanStatsListener, &s.TenantConsumptionListener,
	)
	s.Input.Init(s.Ctx)
}

type indexJoinState uint8

const (
	indexJoinConstructingSpans indexJoinState = iota
	indexJoinScanning
	indexJoinDone
)

// indexLookupIntegrityAssertionEvery rate-limits suppressed assertion reports.
// It's a util.EveryN, not a log.EveryN, so vmodule can't bypass the limit.
var indexLookupIntegrityAssertionEvery = util.EveryMono(10 * time.Second)

// Next is part of the Operator interface.
func (s *ColIndexJoin) Next() (coldata.Batch, *execinfrapb.ProducerMetadata) {
	for {
		switch s.state {
		case indexJoinConstructingSpans:
			for {
				if readMore, meta := s.next(); meta != nil {
					return nil, meta
				} else if !readMore {
					break
				}
				// Because index joins discard input rows, we do not have to maintain a
				// reference to input tuples after span generation. So, we can discard
				// the input batch reference on each iteration.
				endIdx := s.findEndIndex(s.rowCount > 0)
				// If we have a limit hint, make sure we don't include more rows
				// than needed.
				if l := s.limitHintHelper.LimitHint(); l != 0 && s.rowCount+int64(endIdx-s.startIdx) > l {
					endIdx = s.startIdx + int(l-s.rowCount)
				}
				s.rowCount += int64(endIdx - s.startIdx)
				s.spanAssembler.ConsumeBatch(s.batch, s.startIdx, endIdx)
				s.startIdx = endIdx
				if l := s.limitHintHelper.LimitHint(); l != 0 && s.rowCount == l {
					// Reached the limit hint. Note that rowCount cannot be
					// larger than l because we chopped the former off above.
					break
				}
				if endIdx < s.batch.Length() {
					// Reached the memory limit.
					break
				}
			}
			if err := s.limitHintHelper.ReadSomeRows(s.rowCount); err != nil {
				colexecerror.InternalError(err)
			}
			spans := s.spanAssembler.GetSpans()
			if len(spans) == 0 {
				// No lookups left to perform.
				s.state = indexJoinDone
				continue
			}

			if !s.usesStreamer && !s.maintainOrdering {
				// Sort the spans when !maintainOrdering. This allows lower layers to
				// optimize iteration over the data. Note that the looked up rows are
				// output unchanged, in the retrieval order, so it is not safe to do
				// this when maintainOrdering is true (the ordering to be maintained
				// may be different than the ordering in the index).
				//
				// We don't want to sort the spans here if we're using the
				// Streamer since it will perform the sort on its own.
				sort.Sort(spans)
			}

			// For memory accounting, we assume the index join will return
			// exactly one output row per input row. This is true most of the
			// time, except when the locking wait policy is SKIP LOCKED.
			s.cf.setEstimatedRowCount(uint64(s.rowCount))
			s.scanRowCounts.expected = s.rowCount
			// Note that the fetcher takes ownership of the spans slice - it
			// will modify it and perform the memory accounting. We don't care
			// about the modification here, but we want to be conscious about
			// the memory accounting - we don't double count for any memory of
			// spans because the spanAssembler released all of the relevant
			// memory from its account in GetSpans().
			if err := s.cf.StartScan(
				s.Ctx,
				spans,
				true, /* parallelize */
				rowinfra.NoBytesLimit,
				rowinfra.NoRowLimit,
			); err != nil {
				colexecerror.InternalError(err)
			}
			s.state = indexJoinScanning
		case indexJoinScanning:
			batch, err := s.cf.NextBatch(s.Ctx)
			if err != nil {
				colexecerror.InternalError(err)
			}
			if batch.Selection() != nil {
				colexecerror.InternalError(
					errors.AssertionFailedf("unexpected selection vector on the batch coming from CFetcher"))
			}
			n := batch.Length()
			if n == 0 {
				// NB: the fetcher has just been closed automatically, so it
				// released all of the resources. We now have to tell the
				// ColSpanAssembler to account for the spans slice since it
				// still has the references to it.
				s.spanAssembler.AccountForSpans()
				s.state = indexJoinConstructingSpans
				s.mem.inputBatchSize = 0
				s.rowCount = 0
				if err := s.assertScanRowCounts(); err != nil {
					err = errors.Wrapf(err,
						"table %d (%s) might have a dangling or duplicate index entry "+
							"(txn %s, read timestamp %s)",
						s.fetchSpec.TableID, s.fetchSpec.TableName, s.txn.ID(), s.txn.ReadTimestamp(),
					)
					err = errors.WithHintf(err,
						"run INSPECT TABLE %s to check for index corruption",
						tree.NameString(s.fetchSpec.TableName),
					)
					if !execinfra.IndexLookupIntegrityAssertionDisabled.Get(&s.flowCtx.Cfg.Settings.SV) {
						colexecerror.InternalError(err)
					}
					if indexLookupIntegrityAssertionEvery.ShouldProcess(crtime.NowMono()) {
						sqltelemetry.RecordError(s.Ctx, err, &s.flowCtx.Cfg.Settings.SV)
					}
				}
				s.scanRowCounts.actual = 0
				continue
			}
			s.scanRowCounts.actual += int64(n)
			s.mu.Lock()
			s.mu.rowsRead += int64(n)
			s.mu.Unlock()
			return batch, nil
		case indexJoinDone:
			// Eagerly close the index joiner. Note that closeInternal() is
			// idempotent, so it's ok if it'll be closed again.
			s.closeInternal()
			return coldata.ZeroBatch, nil
		}
	}
}

// findEndIndex returns an index endIdx into s.batch such that generating spans
// for rows in the interval [s.startIdx, endIdx) will get as close to the memory
// limit as possible without exceeding it, subject to the length of the batch.
// If no spans have been generated so far, the interval will include at least
// one row to ensure that progress is made. If no more spans should be generated
// for the current iteration, endIdx == s.startIdx.
func (s *ColIndexJoin) findEndIndex(hasSpans bool) (endIdx int) {
	n := s.batch.Length()
	if n == 0 || s.startIdx >= n || s.mem.inputBatchSize >= s.mem.inputBatchSizeLimit {
		// No more spans should be generated.
		return s.startIdx
	}
	if s.mem.inputBatchSize+s.mem.currentBatchSize <= s.mem.inputBatchSizeLimit {
		// The entire batch fits within the memory limit.
		s.mem.inputBatchSize += s.mem.currentBatchSize
		return n
	}
	for endIdx = s.startIdx; endIdx < n; endIdx++ {
		s.mem.inputBatchSize += s.getRowSize(endIdx)
		if s.mem.inputBatchSize > s.mem.inputBatchSizeLimit {
			// The current row (but not the previous) brings us to or over the memory
			// limit, so use it as the exclusive end index.
			break
		}
		if s.mem.inputBatchSize == s.mem.inputBatchSizeLimit {
			// The current row exactly meets the memory limit. Increment idx in order
			// to make it exclusive.
			endIdx++
			break
		}
	}
	if !hasSpans && endIdx == s.startIdx {
		// We must generate spans for at least one row in order to make progress.
		return s.startIdx + 1
	}
	return endIdx
}

// getRowSize calculates the size of the row stored at index i in the current
// batch. Note that it accounts only for the size of the data itself, and
// ignores extra overhead such as selection vectors or byte offsets.
func (s *ColIndexJoin) getRowSize(idx int) int64 {
	rowSize := s.mem.constRowSize
	if s.mem.hasVarSizeCols {
		for i := range s.mem.byteLikeCols {
			rowSize += adjustMemEstimate(s.mem.byteLikeCols[i].ElemSize(idx))
		}
		for i := range s.mem.decimalCols {
			rowSize += adjustMemEstimate(int64(s.mem.decimalCols[i][idx].Size()))
		}
		for i := range s.mem.datumCols {
			memEstimate := int64(s.mem.datumCols[i].Get(idx).(tree.Datum).Size()) + memsize.DatumOverhead
			rowSize += adjustMemEstimate(memEstimate)
		}
	}
	return rowSize
}

// assertScanRowCounts performs assertions to prevent silently returning
// incorrect results, e.g., if an index is corrupt. In the common case, the
// number of fetched rows in an index join should be equal to the number of
// input rows. The only exception is when the locking wait policy is
// SKIP LOCKED, in which case the number of fetched rows may be less than
// the number of input rows, but never greater.
func (s *ColIndexJoin) assertScanRowCounts() error {
	if s.lockingWaitPolicy == descpb.ScanLockingWaitPolicy_SKIP_LOCKED {
		if s.scanRowCounts.actual > s.scanRowCounts.expected {
			return errors.AssertionFailedf(
				"expected to fetch no more than %d rows, found %d",
				s.scanRowCounts.expected, s.scanRowCounts.actual,
			)
		}
	} else {
		if s.scanRowCounts.actual != s.scanRowCounts.expected {
			return errors.AssertionFailedf(
				"expected to fetch %d rows, found %d",
				s.scanRowCounts.expected, s.scanRowCounts.actual,
			)
		}
	}
	return nil
}

// getBatchSize calculates the size of the entire current batch. Note that it
// accounts only for the size of the data itself, and ignores extra overhead
// such as selection vectors or byte offsets. getBatchSize is not exactly
// equivalent to calling getRowSize for every row, but it is not necessary for
// the accounting to be exact, anyway.
func (s *ColIndexJoin) getBatchSize() int64 {
	n := s.batch.Length()
	batchSize := colmem.GetBatchMemSize(s.batch)
	batchSize += int64(n*s.batch.Width()) * memEstimateAdditive
	batchSize += int64(n) * int64(rowenc.EncDatumRowOverhead)
	return batchSize
}

// next pulls the next input batch (if the current one is entirely finished)
// and performs initial processing of the batch. This includes performing
// interface conversions up front and retrieving the overall memory footprint of
// the data. next returns false once the input is finished, and otherwise true.
func (s *ColIndexJoin) next() (bool, *execinfrapb.ProducerMetadata) {
	if s.batch == nil || s.startIdx >= s.batch.Length() {
		// The current batch is finished.
		var meta *execinfrapb.ProducerMetadata
		s.batch, meta = s.Input.Next()
		if meta != nil {
			return false, meta
		}
		s.startIdx = 0
		if s.batch.Length() == 0 {
			return false, nil
		}
		s.mem.currentBatchSize = s.getBatchSize()
	}
	if !s.mem.hasVarSizeCols {
		return true, nil
	}
	s.mem.byteLikeCols = s.mem.byteLikeCols[:0]
	s.mem.decimalCols = s.mem.decimalCols[:0]
	s.mem.datumCols = s.mem.datumCols[:0]
	for i, ok := s.mem.varSizeVecIdxs.Next(0); ok; i, ok = s.mem.varSizeVecIdxs.Next(i + 1) {
		vec := s.batch.ColVec(i)
		switch vec.CanonicalTypeFamily() {
		case types.BytesFamily:
			s.mem.byteLikeCols = append(s.mem.byteLikeCols, vec.Bytes())
		case types.JsonFamily:
			s.mem.byteLikeCols = append(s.mem.byteLikeCols, &vec.JSON().Bytes)
		case types.DecimalFamily:
			s.mem.decimalCols = append(s.mem.decimalCols, vec.Decimal())
		case typeconv.DatumVecCanonicalTypeFamily:
			s.mem.datumCols = append(s.mem.datumCols, vec.Datum())
		}
	}
	return true, nil
}

// DrainMeta is part of the colexecop.MetadataSource interface.
func (s *ColIndexJoin) DrainMeta() []execinfrapb.ProducerMetadata {
	var trailingMeta []execinfrapb.ProducerMetadata
	if tfs := execinfra.GetLeafTxnFinalState(s.Ctx, s.txn); tfs != nil {
		trailingMeta = append(trailingMeta, execinfrapb.ProducerMetadata{LeafTxnFinalState: tfs})
	}
	meta := execinfrapb.GetProducerMeta()
	meta.Metrics = execinfrapb.GetMetricsMeta()
	meta.Metrics.BytesRead = s.GetBytesRead()
	meta.Metrics.RowsRead = s.GetRowsRead()
	meta.Metrics.KVCPUTime = s.GetKVResponseCPUTime()
	trailingMeta = append(trailingMeta, *meta)
	if !s.flowCtx.Gateway {
		if trace := tracing.SpanFromContext(s.Ctx).GetConfiguredRecording(); trace != nil {
			trailingMeta = append(trailingMeta, execinfrapb.ProducerMetadata{TraceData: trace})
		}
	}
	return trailingMeta
}

// GetBytesRead is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetBytesRead() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cf.getBytesRead()
}

// GetKVPairsRead is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetKVPairsRead() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cf.getKVPairsRead()
}

// GetKVResponseCPUTime is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetKVResponseCPUTime() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cf.getKVCPUTime()
}

// GetRowsRead is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetRowsRead() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mu.rowsRead
}

// GetBatchRequestsIssued is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetBatchRequestsIssued() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cf.getBatchRequestsIssued()
}

// GetKVCPUTime is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) GetKVCPUTime() time.Duration {
	return s.cf.cpuStopWatch.Elapsed()
}

// UsedStreamer is part of the colexecop.KVReader interface.
func (s *ColIndexJoin) UsedStreamer() bool {
	return s.usesStreamer
}

// inputBatchSizeLimit is a batch size limit for the number of input rows that
// will be used to form lookup spans for each scan. This is used as a proxy for
// result batch size in order to prevent OOMs, because index joins do not limit
// result batches. TODO(drewk): once the Streamer work is finished, the fetcher
// logic will be able to control result size without sacrificing parallelism, so
// we can remove this limit.
var inputBatchSizeLimit = int64(metamorphic.ConstantWithTestRange(
	"ColIndexJoin-batch-size",
	productionIndexJoinBatchSize, /* defaultValue */
	1,                            /* min */
	productionIndexJoinBatchSize, /* max */
))

// This number was copy-pasted from
// execinfra.joinReaderIndexJoinStrategyBatchSizeDefault.
const productionIndexJoinBatchSize = 4 << 20 /* 4MiB */

var usingStreamerInputBatchSizeLimit = int64(metamorphic.ConstantWithTestRange(
	"ColIndexJoin-using-streamer-batch-size",
	productionIndexJoinUsingStreamerBatchSize, /* defaultValue */
	1, /* min */
	productionIndexJoinUsingStreamerBatchSize, /* max */
))

// This number was chosen with running tpchvec/bench roachtest using TPCH
// queries 4, 5, 6, 10, 12, 14, 15, 16.
const productionIndexJoinUsingStreamerBatchSize = 8 << 20 /* 8MiB */

// IndexJoinStreamerBatchSize determines the size of input batches used to
// construct a single lookup KV batch by the ColIndexJoin when it is using the
// Streamer API.
var IndexJoinStreamerBatchSize = settings.RegisterByteSizeSetting(
	settings.ApplicationLevel,
	"sql.distsql.index_join_streamer.batch_size",
	"size limit on the input rows to construct a single lookup KV batch "+
		"(by the ColIndexJoin operator when using the Streamer API)",
	productionIndexJoinUsingStreamerBatchSize,
	settings.PositiveInt,
)

func getIndexJoinBatchSize(
	useStreamer bool, forceProductionValue bool, sd *sessiondata.SessionData,
) int64 {
	if useStreamer {
		if forceProductionValue {
			if sd.IndexJoinStreamerBatchSize == 0 {
				// In some tests the session data might not be set - use the
				// default value then.
				return productionIndexJoinUsingStreamerBatchSize
			}
			return sd.IndexJoinStreamerBatchSize
		}
		return usingStreamerInputBatchSizeLimit
	}
	if forceProductionValue {
		return execinfra.GetIndexJoinBatchSize(sd)
	}
	return inputBatchSizeLimit
}

// NewColIndexJoin creates a new ColIndexJoin operator.
func NewColIndexJoin(
	ctx context.Context,
	allocator *colmem.Allocator,
	fetcherAllocator *colmem.Allocator,
	kvFetcherMemAcc *mon.BoundAccount,
	streamerBudgetAcc *mon.BoundAccount,
	flowCtx *execinfra.FlowCtx,
	processorID int32,
	input colexecop.Operator,
	spec *execinfrapb.JoinReaderSpec,
	post *execinfrapb.PostProcessSpec,
	inputTypes []*types.T,
	diskMonitor *mon.BytesMonitor,
	typeResolver *descs.DistSQLTypeResolver,
) (*ColIndexJoin, error) {
	// NB: we hit this with a zero NodeID (but !ok) with multi-tenancy.
	if nodeID, ok := flowCtx.NodeID.OptionalNodeID(); nodeID == 0 && ok {
		return nil, errors.AssertionFailedf("attempting to create a ColIndexJoin with uninitialized NodeID")
	}
	if !spec.LookupExpr.Empty() {
		return nil, errors.AssertionFailedf("non-empty lookup expressions are not supported for index joins")
	}
	if !spec.RemoteLookupExpr.Empty() {
		return nil, errors.AssertionFailedf("non-empty remote lookup expressions are not supported for index joins")
	}
	if !spec.OnExpr.Empty() {
		return nil, errors.AssertionFailedf("non-empty ON expressions are not supported for index joins")
	}

	tableArgs, err := populateTableArgs(ctx, &spec.FetchSpec, typeResolver, false /* allowUnhydratedEnums */)
	if err != nil {
		return nil, err
	}

	totalMemoryLimit := execinfra.GetWorkMemLimit(flowCtx)
	cFetcherMemoryLimit := totalMemoryLimit

	var kvFetcher *row.KVFetcher
	useStreamer, txn, err := flowCtx.UseStreamer(ctx)
	if err != nil {
		return nil, err
	}
	if useStreamer {
		if streamerBudgetAcc == nil {
			return nil, errors.AssertionFailedf("streamer budget account is nil when the Streamer API is desired")
		}
		// Keep 1/16th of the memory limit for the output batch of the cFetcher,
		// another 1/16th of the limit for the input tuples buffered by the index
		// joiner, and we'll give the remaining memory to the streamer budget
		// below.
		cFetcherMemoryLimit = int64(math.Ceil(float64(totalMemoryLimit) / 16.0))
		streamerBudgetLimit := 14 * cFetcherMemoryLimit
		// When we have SplitFamilyIDs with more than one family ID, then it's
		// possible for a single lookup span to be split into multiple "family"
		// spans, and in order to preserve the invariant that all KVs for a
		// single SQL row are contiguous we must ask the streamer to preserve
		// the ordering. See #113013 for an example.
		maintainOrdering := spec.MaintainOrdering || len(spec.SplitFamilyIDs) > 1
		if flowCtx.EvalCtx.SessionData().StreamerAlwaysMaintainOrdering {
			maintainOrdering = true
		}
		var diskBuffer kvstreamer.ResultDiskBuffer
		if maintainOrdering {
			if diskMonitor == nil {
				return nil, errors.AssertionFailedf("diskMonitor is nil when ordering needs to be maintained")
			}
			// Explicitly create a separate memory account bound to the
			// unlimited monitor here - this passes ownership to the disk buffer
			// which will close the acc.
			diskBufferMemAcc := streamerBudgetAcc.Monitor().MakeBoundAccount()
			diskBuffer = rowcontainer.NewKVStreamerResultDiskBuffer(
				flowCtx.Cfg.TempStorage, diskBufferMemAcc, diskMonitor, false, /* reverse */
			)
		}
		kvFetcher = row.NewStreamingKVFetcher(
			flowCtx.Cfg.DistSender,
			flowCtx.Cfg.KVStreamerMetrics,
			flowCtx.Stopper(),
			txn,
			flowCtx.Cfg.Settings,
			flowCtx.EvalCtx.SessionData(),
			spec.LockingWaitPolicy,
			spec.LockingStrength,
			spec.LockingDurability,
			streamerBudgetLimit,
			streamerBudgetAcc,
			maintainOrdering,
			true, /* singleRowLookup */
			int(spec.FetchSpec.MaxKeysPerRow),
			false, /* reverse */
			diskBuffer,
			kvFetcherMemAcc,
			spec.FetchSpec.External,
			tableArgs.RequiresRawMVCCValues(),
			flowCtx.EvalCtx.WorkloadID,
			flowCtx.EvalCtx.WorkloadType,
		)
	} else {
		kvFetcher = row.NewKVFetcher(
			txn,
			nil,   /* bsHeader */
			false, /* reverse */
			tableArgs.RequiresRawMVCCValues(),
			spec.LockingStrength,
			spec.LockingWaitPolicy,
			spec.LockingDurability,
			flowCtx.EvalCtx.SessionData().LockTimeout,
			flowCtx.EvalCtx.SessionData().DeadlockTimeout,
			kvFetcherMemAcc,
			flowCtx.EvalCtx.TestingKnobs.ForceProductionValues,
			spec.FetchSpec.External,
			flowCtx.EvalCtx.WorkloadID,
			flowCtx.EvalCtx.WorkloadType,
		)
	}

	shouldCollectStats := execstats.ShouldCollectStats(ctx, flowCtx.CollectStats)
	fetcher := cFetcherPool.Get().(*cFetcher)
	fetcher.cFetcherArgs = cFetcherArgs{
		cFetcherMemoryLimit,
		// Note that the correct estimated row count will be set by the index
		// joiner for each set of spans to read.
		0, /* estimatedRowCount */
		flowCtx.TraceKV,
		false, /* singleUse */
		shouldCollectStats,
		false, /* alwaysReallocate */
		txn,
		flowCtx.Codec().TenantID,
		flowCtx.EvalCtx.WorkloadID,
		flowCtx.EvalCtx.WorkloadType,
	}
	if err = fetcher.Init(
		fetcherAllocator, kvFetcher, tableArgs,
	); err != nil {
		fetcher.Release()
		return nil, err
	}

	spanAssembler := colexecspan.NewColSpanAssembler(
		flowCtx.Codec(), allocator, &spec.FetchSpec, spec.SplitFamilyIDs, inputTypes,
	)

	op := &ColIndexJoin{
		OneInputNode:      colexecop.NewOneInputNode(input),
		flowCtx:           flowCtx,
		processorID:       processorID,
		cf:                fetcher,
		fetchSpec:         &spec.FetchSpec,
		spanAssembler:     spanAssembler,
		ResultTypes:       tableArgs.typs,
		maintainOrdering:  spec.MaintainOrdering,
		txn:               txn,
		usesStreamer:      useStreamer,
		limitHintHelper:   execinfra.MakeLimitHintHelper(spec.LimitHint, post),
		lockingWaitPolicy: spec.LockingWaitPolicy,
	}
	op.mem.inputBatchSizeLimit = getIndexJoinBatchSize(
		useStreamer, flowCtx.EvalCtx.TestingKnobs.ForceProductionValues, flowCtx.EvalCtx.SessionData(),
	)
	op.prepareMemLimit(inputTypes)
	if useStreamer && cFetcherMemoryLimit < op.mem.inputBatchSizeLimit {
		// If we have a low workmem limit, then we want to reduce the input
		// batch size limit.
		//
		// The Streamer gets most of workmem as its budget which accounts for
		// two usages - for the footprint of the spans themselves in the
		// enqueued requests as well as the footprint of the responses received
		// by the Streamer. If we don't reduce the input batch size limit here,
		// then 8MiB value will be used, and the constructed spans (i.e. the
		// enqueued requests) alone might exceed the budget leading to the
		// Streamer erroring out in Enqueue().
		op.mem.inputBatchSizeLimit = cFetcherMemoryLimit
	}
	if shouldCollectStats {
		if flowTxn := flowCtx.EvalCtx.Txn; flowTxn != nil {
			op.ContentionEventsListener.Init(flowTxn.ID())
		}
	}

	return op, nil
}

// prepareMemLimit sets up the fields used to limit lookup batch size.
func (s *ColIndexJoin) prepareMemLimit(inputTypes []*types.T) {
	// Add the EncDatum overhead to ensure parity with row engine size limits.
	s.mem.constRowSize = int64(rowenc.EncDatumRowOverhead)
	for i, t := range inputTypes {
		switch typeconv.TypeFamilyToCanonicalTypeFamily(t.Family()) {
		case
			types.BoolFamily,
			types.IntFamily,
			types.FloatFamily,
			types.TimestampTZFamily,
			types.IntervalFamily:
			s.mem.constRowSize += adjustMemEstimate(colmem.GetFixedSizeTypeSize(t))
		case
			types.DecimalFamily,
			types.BytesFamily,
			types.JsonFamily,
			typeconv.DatumVecCanonicalTypeFamily:
			s.mem.varSizeVecIdxs.Add(i)
			s.mem.hasVarSizeCols = true
		default:
			colexecerror.InternalError(errors.AssertionFailedf("unhandled type %s", t))
		}
	}
	s.mem.hasVarSizeCols = !s.mem.varSizeVecIdxs.Empty()
}

var (
	// memEstimateAdditive is an additive correction that simulates the overhead
	// of the EncDatum struct the row engine uses to store values.
	memEstimateAdditive = int64(rowenc.EncDatumOverhead)

	// memEstimateMultiplier is a multiplicative correction that simulates the
	// overhead of the encoded bytes field of EncDatum objects. It is somewhat
	// arbitrary, but the size of the 'encoded' field should not greatly exceed
	// the size of the decoded value, so the result should not be too far off.
	memEstimateMultiplier = int64(2)
)

// adjustMemEstimate attempts to adjust the given estimate for the size of a
// single data value to reflect what the size would be in the row engine. This
// is necessary in order to achieve similar batch sizes to the row-wise index
// joiner. Until the Streamer work is finished, increasing batch size could
// increase cluster instability.
func adjustMemEstimate(estimate int64) int64 {
	return estimate*memEstimateMultiplier + memEstimateAdditive
}

// Release implements the execinfra.Releasable interface.
func (s *ColIndexJoin) Release() {
	s.cf.Release()
	s.spanAssembler.Release()
	*s = ColIndexJoin{}
}

// Close implements the colexecop.Closer interface.
func (s *ColIndexJoin) Close(context.Context) error {
	s.closeInternal()
	if s.tracingSpan != nil {
		s.tracingSpan.Finish()
		s.tracingSpan = nil
	}
	return nil
}

// closeInternal is a subset of Close() which doesn't finish the operator's
// span.
func (s *ColIndexJoin) closeInternal() {
	// Note that we're using the context of the ColIndexJoin rather than the
	// argument of Close() because the ColIndexJoin derives its own tracing
	// span.
	ctx := s.EnsureCtx()
	s.cf.Close(ctx)
	s.spanAssembler.Close()
	s.batch = nil
}
