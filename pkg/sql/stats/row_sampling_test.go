// Copyright 2017 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package stats

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"unsafe"

	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/sql/rowenc"
	"github.com/cockroachdb/cockroach/pkg/sql/rowenc/valueside"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/catid"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/eval"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/util/intsets"
	"github.com/cockroachdb/cockroach/pkg/util/mon"
	"github.com/cockroachdb/cockroach/pkg/util/randutil"
	"github.com/stretchr/testify/require"
)

// runSampleTest feeds rows with the given ranks through a reservoir
// of a given size and verifies the results are correct.
func runSampleTest(
	t *testing.T, numSamples, expectedNumSamples int, ranks []int, memAcc *mon.BoundAccount,
) {
	ctx := context.Background()
	var sr SampleReservoir
	var collationEnv tree.CollationEnvironment
	sr.Init(numSamples, 1, []*types.T{types.Int}, memAcc, intsets.MakeFast(0))
	for _, r := range ranks {
		d := rowenc.DatumToEncDatumUnsafe(types.Int, tree.NewDInt(tree.DInt(r)))
		prevCapacity := sr.Cap()
		if err := sr.SampleRow(ctx, &collationEnv, rowenc.EncDatumRow{d}, uint64(r)); err != nil {
			t.Fatal(err)
		} else if sr.Cap() != prevCapacity {
			t.Logf(
				"samples reduced from %d to %d during SampleRow",
				prevCapacity, sr.Cap(),
			)
		}
	}

	// Verify that the row and the ranks weren't mishandled.
	for _, s := range sr.Get() {
		if *s.Row[0].Datum.(*tree.DInt) != tree.DInt(s.Rank) {
			t.Fatalf(
				"mismatch between row %s and rank %d",
				s.Row.String([]*types.T{types.Int}), s.Rank,
			)
		}
	}

	prevCapacity := sr.Cap()
	values, err := sr.GetNonNullDatums(ctx, memAcc, 0 /* colIdx */)
	if err != nil {
		t.Fatal(err)
	} else if sr.Cap() != prevCapacity {
		t.Logf(
			"samples reduced from %d to %d during GetNonNullDatums",
			prevCapacity, sr.Cap(),
		)
	}

	sampledRanks := make([]int, len(values))
	for i, v := range values {
		sampledRanks[i] = int(*v.(*tree.DInt))
	}

	// Verify that the top (smallest) ranks made it.
	sort.Ints(sampledRanks)
	expected := append([]int(nil), ranks...)
	sort.Ints(expected)
	if len(expected) > expectedNumSamples {
		expected = expected[:expectedNumSamples]
	}
	if !reflect.DeepEqual(expected, sampledRanks) {
		t.Errorf("invalid ranks: %v vs %v", sampledRanks, expected)
	}
}

func TestSampleReservoir(t *testing.T) {
	ctx := context.Background()
	st := cluster.MakeTestingClusterSettings()

	for _, n := range []int{10, 100, 1000, 10000} {
		rng, _ := randutil.NewTestRand()
		ranks := make([]int, n)
		for i := range ranks {
			ranks[i] = rng.Int()
		}
		for _, k := range []int{1, 5, 10, 100} {
			t.Run(fmt.Sprintf("n=%d/k=%d/mem=nolimit", n, k), func(t *testing.T) {
				runSampleTest(t, k, k, ranks, mon.NewStandaloneUnlimitedAccount())
			})
			for _, mem := range []int64{1 << 8, 1 << 10, 1 << 12} {
				t.Run(fmt.Sprintf("n=%d/k=%d/mem=%d", n, k, mem), func(t *testing.T) {
					monitor := mon.NewMonitor(mon.Options{
						Name:      mon.MakeName("test-monitor"),
						Limit:     mem,
						Increment: 1,
						Settings:  st,
					})
					monitor.Start(ctx, nil, mon.NewStandaloneBudget(math.MaxInt64))
					memAcc := monitor.MakeBoundAccount()
					expectedK := k
					if mem == 1<<8 && n > 1 && k > 1 {
						expectedK = 1
					} else if mem == 1<<10 && n > 10 && k > 10 {
						expectedK = 6
					} else if mem == 1<<12 && n > 10 && k > 10 {
						expectedK = 25
					}
					runSampleTest(t, k, expectedK, ranks, &memAcc)
				})
			}
		}
	}
}

func TestTruncateDatum(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	var collationEnv tree.CollationEnvironment
	runTest := func(d, expected tree.Datum) {
		actual := truncateDatum(&collationEnv, d, 10 /* maxBytes */)
		if cmp, err := actual.Compare(ctx, &evalCtx, expected); err != nil {
			t.Fatal(err)
		} else if cmp != 0 {
			t.Fatalf("expected %s but found %s", expected.String(), actual.String())
		}
	}

	original1, err := tree.ParseDBitArray("0110110101111100001100110110101111100001100110110101111" +
		"10000110011011010111110000110011011010111110000110011011010111110000110")
	if err != nil {
		t.Fatal(err)
	}
	expected1, err := tree.ParseDBitArray("0110110101111100001100110110101111100001100110110101111" +
		"1000011001101101011111000")
	if err != nil {
		t.Fatal(err)
	}
	runTest(original1, expected1)

	original2 := tree.DBytes("deadbeef1234567890")
	expected2 := tree.DBytes("deadbeef12")
	runTest(&original2, &expected2)

	original3 := tree.DString("Hello 世界")
	expected3 := tree.DString("Hello 世")
	runTest(&original3, &expected3)

	original4, err := tree.NewDCollatedString(`IT was lovely summer weather in the country, and the golden
corn, the green oats, and the haystacks piled up in the meadows looked beautiful`,
		"en_US", &tree.CollationEnvironment{})
	if err != nil {
		t.Fatal(err)
	}
	expected4, err := tree.NewDCollatedString("IT was lov", "en_US", &tree.CollationEnvironment{})
	if err != nil {
		t.Fatal(err)
	}
	runTest(original4, expected4)
}

// TestSampleReservoirMemAccounting is a regression test for a bug in the memory
// accounting that could lead to "no bytes in account to release" error
// (#128241).
//
// In particular, it constructs such sequence of events that we hit the memory
// budget error in the middle of copying a new row into the reservoir, and then
// later (before the fix was applied) we pop the partially modified row from it,
// deviating from the accounting done so far.
func TestSampleReservoirMemAccounting(t *testing.T) {
	ctx := context.Background()
	st := cluster.MakeTestingClusterSettings()
	var collationEnv tree.CollationEnvironment

	getStringDatum := func(l int) rowenc.EncDatum {
		d := tree.DString(strings.Repeat("a", l))
		return rowenc.DatumToEncDatumUnsafe(types.String, &d)
	}
	// First two rows need 152 bytes each. The third row has the smallest rank,
	// so it wants to replace one of the other rows, but it has a large datum
	// exceeding the memory limit altogether.
	const memLimit = 304
	rows := []rowenc.EncDatumRow{
		{getStringDatum(0), getStringDatum(0)},                 // rank 3
		{getStringDatum(0), getStringDatum(0)},                 // rank 2
		{getStringDatum(maxBytesPerSample), getStringDatum(0)}, // rank 1
	}
	monitor := mon.NewMonitor(mon.Options{
		Name:      mon.MakeName("test-monitor"),
		Limit:     memLimit,
		Increment: 1,
		Settings:  st,
	})
	monitor.Start(ctx, nil, mon.NewStandaloneBudget(math.MaxInt64))
	memAcc := monitor.MakeBoundAccount()
	var sr SampleReservoir
	sr.Init(2, 1, []*types.T{types.String, types.String}, &memAcc, intsets.MakeFast(0, 1))
	require.NoError(t, sr.SampleRow(ctx, &collationEnv, rows[0], 3))
	require.NoError(t, sr.SampleRow(ctx, &collationEnv, rows[1], 2))
	err := sr.SampleRow(ctx, &collationEnv, rows[2], 1)
	require.Error(t, err)
	require.True(t, testutils.IsError(err, "memory budget exceeded"))
}

func TestCopyDatumFromAlloc(t *testing.T) {
	ctx := context.Background()
	evalCtx := eval.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	// requireNotShared checks that copied doesn't reference any of the objects
	// that might have been allocated in batches via a tree.DatumAlloc when
	// decoding orig.
	var requireNotShared func(t *testing.T, orig, copied tree.Datum)
	requireNotShared = func(t *testing.T, orig, copied tree.Datum) {
		switch o := orig.(type) {
		case *tree.DTuple:
			c := copied.(*tree.DTuple)
			require.NotSame(t, o, c)
			require.NotSame(t, unsafe.SliceData(o.D), unsafe.SliceData(c.D))
			for i := range o.D {
				requireNotShared(t, o.D[i], c.D[i])
			}
		case *tree.DArray:
			c := copied.(*tree.DArray)
			require.NotSame(t, o, c)
			require.NotSame(t, unsafe.SliceData(o.Array), unsafe.SliceData(c.Array))
			for i := range o.Array {
				requireNotShared(t, o.Array[i], c.Array[i])
			}
		case *tree.DOidWrapper:
			c := copied.(*tree.DOidWrapper)
			require.NotSame(t, o, c)
			requireNotShared(t, o.Wrapped, c.Wrapped)
		case *tree.DGeography:
			c := copied.(*tree.DGeography)
			require.NotSame(t, o, c)
			require.NotSame(t,
				unsafe.SliceData(o.SpatialObjectRef().EWKB), unsafe.SliceData(c.SpatialObjectRef().EWKB),
			)
		case *tree.DGeometry:
			c := copied.(*tree.DGeometry)
			require.NotSame(t, o, c)
			require.NotSame(t,
				unsafe.SliceData(o.SpatialObjectRef().EWKB), unsafe.SliceData(c.SpatialObjectRef().EWKB),
			)
		default:
			require.NotSame(t, orig, copied)
		}
	}

	// requireCopied checks that copyDatumFromAlloc returns a datum equal to d
	// that doesn't share any batch-allocated objects with it.
	requireCopied := func(t *testing.T, d tree.Datum) {
		copied := copyDatumFromAlloc(d)
		cmp, err := copied.Compare(ctx, &evalCtx, d)
		require.NoError(t, err)
		require.Zero(t, cmp, "expected %s, found %s", d, copied)
		requireNotShared(t, d, copied)
	}

	enumMembers := []string{"a", "b"}
	enumType := types.MakeEnum(catid.TypeIDToOID(500), catid.TypeIDToOID(100500))
	enumType.TypeMeta = types.UserDefinedTypeMetadata{
		Name: &types.UserDefinedTypeName{Schema: "public", Name: "e"},
		EnumData: &types.EnumMetadata{
			LogicalRepresentations:  enumMembers,
			PhysicalRepresentations: [][]byte{{0x40}, {0x80}},
			IsMemberReadOnly:        make([]bool, len(enumMembers)),
		},
	}

	for _, tc := range []struct {
		typ *types.T
		val string
	}{
		{typ: types.Int, val: "1"},
		{typ: types.Float, val: "1.5"},
		{typ: types.Decimal, val: "123456789012345678901234567890.123"},
		{typ: types.String, val: "foo"},
		{typ: types.Name, val: "foo"},
		{typ: types.Bytes, val: `\x0102`},
		{typ: types.VarBit, val: "0101"},
		{typ: types.Date, val: "2026-10-19"},
		{typ: types.Time, val: "12:34:56"},
		{typ: types.TimeTZ, val: "12:34:56+03"},
		{typ: types.Timestamp, val: "2026-10-19 12:34:56"},
		{typ: types.TimestampTZ, val: "2026-10-19 12:34:56+03"},
		{typ: types.Interval, val: "1 day 02:03:04"},
		{typ: types.Uuid, val: "5f3c9a3e-3c1b-4b5a-9e2a-1d2c3b4a5f6e"},
		{typ: types.INet, val: "192.168.0.1/24"},
		{typ: types.Jsonb, val: `{"a": [1, "b"]}`},
		{typ: types.Box2D, val: "BOX(1 2,3 4)"},
		{typ: types.PGLSN, val: "0/1"},
		{typ: types.Oid, val: "123"},
		{typ: types.Geography, val: "POINT(1 2)"},
		{typ: types.Geometry, val: "LINESTRING(0 0, 1 1)"},
		{typ: enumType, val: "b"},
		{typ: types.IntArray, val: "{1,2}"},
		{typ: types.StringArray, val: "{a,b}"},
		{typ: types.MakeTuple([]*types.T{types.Int, types.String}), val: "(1,foo)"},
	} {
		t.Run(tc.typ.SQLString(), func(t *testing.T) {
			parsed, _, err := tree.ParseAndRequireString(tc.typ, tc.val, &evalCtx)
			require.NoError(t, err)
			enc, err := valueside.Encode(nil /* appendTo */, valueside.NoColumnID, parsed)
			require.NoError(t, err)
			// Decode the value via a DatumAlloc, like the fetchers do.
			var da tree.DatumAlloc
			d, _, err := valueside.Decode(&da, tc.typ, enc)
			require.NoError(t, err)
			requireCopied(t, d)
		})
	}

	// Some datums can't be parsed or value-encoded, so allocate them via a
	// DatumAlloc directly.
	t.Run("encoded key", func(t *testing.T) {
		var da tree.DatumAlloc
		requireCopied(t, da.NewDEncodedKey(tree.DEncodedKey("\x01\x02")))
	})
	t.Run("jsonpath", func(t *testing.T) {
		parsed, err := tree.ParseDJsonpath("$.a[*]")
		require.NoError(t, err)
		var da tree.DatumAlloc
		requireCopied(t, da.NewDJsonpath(*parsed.(*tree.DJsonpath)))
	})

	// Singleton datums must be returned as is.
	require.Equal(t, tree.DNull, copyDatumFromAlloc(tree.DNull))
	require.Same(t, tree.DBoolTrue, copyDatumFromAlloc(tree.DBoolTrue))
}

// TestCopyDatumFromAllocCoversDatumAlloc verifies that copyDatumFromAlloc
// copies the datums returned by every tree.DatumAlloc method, so that a datum
// type added to DatumAlloc must also be added to copyDatumFromAlloc.
func TestCopyDatumFromAllocCoversDatumAlloc(t *testing.T) {
	// unchecked maps the DatumAlloc methods that don't need to be checked to
	// the reason why.
	unchecked := map[string]string{
		"NewDatums":                 "returns a slice which is reallocated for tuples and arrays",
		"NewDCollatedString":        "doesn't allocate in batches",
		"NewDCollatedStringFromKey": "doesn't allocate in batches",
		"NewDCIText":                "doesn't allocate in batches",
		"NewDCITextFromKey":         "doesn't allocate in batches",
		"NewDACLItem":               "wraps NewDString (an empty string isn't a valid aclitem)",
		"NewDVoid":                  "DVoid is zero-sized (all point to &runtime.zerobase)",
	}
	datumType := reflect.TypeOf((*tree.Datum)(nil)).Elem()
	errorType := reflect.TypeOf((*error)(nil)).Elem()
	daType := reflect.TypeOf(&tree.DatumAlloc{})
	for i := 0; i < daType.NumMethod(); i++ {
		m := daType.Method(i)
		if _, ok := unchecked[m.Name]; ok || !strings.HasPrefix(m.Name, "NewD") {
			continue
		}
		t.Run(m.Name, func(t *testing.T) {
			// The first input is the receiver, and the remaining ones (if any)
			// are set to their zero values.
			in := []reflect.Value{reflect.ValueOf(&tree.DatumAlloc{})}
			for j := 1; j < m.Type.NumIn(); j++ {
				in = append(in, reflect.Zero(m.Type.In(j)))
			}
			// The method must return a datum, optionally with an error.
			numOut := m.Type.NumOut()
			require.True(t, numOut == 1 || (numOut == 2 && m.Type.Out(1) == errorType),
				"unexpected signature %s", m.Type)
			require.True(t, m.Type.Out(0).Implements(datumType), "unexpected signature %s", m.Type)
			out := m.Func.Call(in)
			if numOut == 2 && !out[1].IsNil() {
				require.NoError(t, out[1].Interface().(error))
			}
			d := out[0].Interface().(tree.Datum)
			require.NotSame(t, d, copyDatumFromAlloc(d))
		})
	}
}

// TestSampleReservoirDoesNotRetainDatumAllocMemory is a regression test for a
// bounded memory leak when collecting stats on virtual computed columns
// (cockroachdb/cockroach#147553). It verifies that sampled rows whose datums
// were allocated via a shared tree.DatumAlloc do not keep the other datums from
// that allocation alive.
func TestSampleReservoirDoesNotRetainDatumAllocMemory(t *testing.T) {
	ctx := context.Background()
	var collationEnv tree.CollationEnvironment
	const numRows = 64
	const wideSize = 1 << 20 // 1MiB
	var sr SampleReservoir
	sr.Init(
		numRows, 1, []*types.T{types.String, types.String},
		mon.NewStandaloneUnlimitedAccount(), intsets.MakeFast(0, 1),
	)

	heapAlloc := func() int64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	before := heapAlloc()
	func() {
		// Every row has a short string, which isn't truncated when sampled,
		// and a wide one, both allocated via the same DatumAlloc, like the
		// tableReader output.
		var da tree.DatumAlloc
		row := make(rowenc.EncDatumRow, 2)
		for i := 0; i < numRows; i++ {
			short := da.NewDString(tree.DString(fmt.Sprintf("short-%d", i)))
			wide := da.NewDString(tree.DString(strings.Repeat("x", wideSize)))
			row[0] = rowenc.DatumToEncDatumUnsafe(types.String, short)
			row[1] = rowenc.DatumToEncDatumUnsafe(types.String, wide)
			require.NoError(t, sr.SampleRow(ctx, &collationEnv, row, uint64(i)))
		}
	}()
	// All rows are kept, but the reservoir only needs the short strings and
	// the truncated copies of the wide ones, so the wide strings must have
	// been released.
	retained := heapAlloc() - before
	require.Len(t, sr.Get(), numRows)
	require.Less(t, retained, int64(numRows*wideSize/4))
}
